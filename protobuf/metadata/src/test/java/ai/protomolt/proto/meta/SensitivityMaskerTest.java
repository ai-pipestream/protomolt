package ai.protomolt.proto.meta;

import ai.protomolt.proto.meta.testdata.AnnotatedDoc;
import ai.protomolt.proto.meta.testdata.MaskerDoc;
import ai.protomolt.proto.meta.testdata.RequiredDoc;
import ai.protomolt.proto.meta.testdata.RequiredNested;
import ai.protomolt.proto.meta.testdata.RequiredNestedHolder;
import ai.protomolt.proto.meta.testdata.SecretNote;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;
import com.google.protobuf.DynamicMessage;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The masker's traversal must reach sensitive data wherever the schema can put it — in
 * particular inside protobuf maps, both when the map field itself is classed and when a
 * message-valued map entry carries classed fields — and encrypted values must be bound to
 * the field they were sealed under.
 */
class SensitivityMaskerTest {

    private static final byte[] KEY =
            "0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8);

    private static MaskerDoc doc() {
        return MaskerDoc.newBuilder()
                .setName("visible")
                .setEmail("pat@example.com")
                .setToken(ByteString.copyFromUtf8("s3cr3t"))
                .putPlainAttrs("color", "blue")
                .putSecretAttrs("ssn", "123-45-6789")
                .putSecretAttrs("phone", "555-0100")
                .putNotes("a", SecretNote.newBuilder().setBody("hidden").setLabel("keep").build())
                .putChildren("kid", MaskerDoc.newBuilder()
                        .setEmail("child@example.com")
                        .putSecretAttrs("dob", "2001-01-01")
                        .build())
                .addEntries(SecretNote.newBuilder().setBody("listed").setLabel("open").build())
                .putCounts("logins", 42)
                .build();
    }

    @Test
    void redactReachesEveryMapPosition() {
        var result = SensitivityMasker.mask(doc(), Set.of("pii"),
                SensitivityMasker.Strategy.REDACT);
        MaskerDoc masked = (MaskerDoc) result.message();

        // Untouched: unclassed scalar, unclassed map, other-class bytes.
        assertThat(masked.getName()).isEqualTo("visible");
        assertThat(masked.getPlainAttrsMap()).containsEntry("color", "blue");
        assertThat(masked.getToken().toStringUtf8()).isEqualTo("s3cr3t");

        // Classed scalar.
        assertThat(masked.getEmail()).isEqualTo("***");
        // Classed map field: every entry's value redacts, keys stay.
        assertThat(masked.getSecretAttrsMap())
                .containsEntry("ssn", "***")
                .containsEntry("phone", "***");
        // Message-valued map entry: the classed nested field redacts, the rest stays.
        assertThat(masked.getNotesMap().get("a").getBody()).isEqualTo("***");
        assertThat(masked.getNotesMap().get("a").getLabel()).isEqualTo("keep");
        // A map of messages that themselves contain maps: full recursion.
        assertThat(masked.getChildrenMap().get("kid").getEmail()).isEqualTo("***");
        assertThat(masked.getChildrenMap().get("kid").getSecretAttrsMap())
                .containsEntry("dob", "***");
        // Repeated message.
        assertThat(masked.getEntries(0).getBody()).isEqualTo("***");
        assertThat(masked.getEntries(0).getLabel()).isEqualTo("open");
        // Classed map with non-string values: cleared, a redacted number would still lie.
        assertThat(masked.getCountsMap()).isEmpty();

        assertThat(result.maskedPaths()).contains(
                "email", "secret_attrs", "counts",
                "notes[a].body", "children[kid].email", "children[kid].secret_attrs",
                "entries.body");
    }

    @Test
    void removeClearsClassedFieldsIncludingMaps() {
        MaskerDoc masked = (MaskerDoc) SensitivityMasker.mask(doc(), Set.of("pii"),
                SensitivityMasker.Strategy.REMOVE).message();
        assertThat(masked.getEmail()).isEmpty();
        assertThat(masked.getSecretAttrsMap()).isEmpty();
        assertThat(masked.getCountsMap()).isEmpty();
        assertThat(masked.getNotesMap().get("a").getBody()).isEmpty();
        assertThat(masked.getNotesMap().get("a").getLabel()).isEqualTo("keep");
        assertThat(masked.getChildrenMap().get("kid").getSecretAttrsMap()).isEmpty();
    }

    @Test
    void encryptRoundTripsEverywhereIncludingMapValues() {
        MaskerDoc sealed = (MaskerDoc) SensitivityMasker.mask(doc(), Set.of("pii", "secret"),
                SensitivityMasker.Strategy.ENCRYPT, KEY).message();
        assertThat(sealed.getEmail()).isNotEqualTo("pat@example.com");
        assertThat(sealed.getSecretAttrsMap().get("ssn")).isNotEqualTo("123-45-6789");
        assertThat(sealed.getNotesMap().get("a").getBody()).isNotEqualTo("hidden");
        assertThat(sealed.getToken().toStringUtf8()).isNotEqualTo("s3cr3t");

        // The classed int64 map cannot hold ciphertext, so ENCRYPT clears it for good.
        assertThat(sealed.getCountsMap()).isEmpty();

        MaskerDoc opened = (MaskerDoc) SensitivityMasker.mask(sealed, Set.of("pii", "secret"),
                SensitivityMasker.Strategy.DECRYPT, KEY).message();
        assertThat(opened).isEqualTo(doc().toBuilder().clearCounts().build());
    }

    @Test
    void ciphertextIsBoundToItsField() {
        MaskerDoc sealed = (MaskerDoc) SensitivityMasker.mask(doc(), Set.of("pii"),
                SensitivityMasker.Strategy.ENCRYPT, KEY).message();
        // Move email's ciphertext into a note body (same class, same string type).
        MaskerDoc swapped = sealed.toBuilder()
                .putNotes("a", sealed.getNotesOrThrow("a").toBuilder()
                        .setBody(sealed.getEmail())
                        .build())
                .build();
        assertThatThrownBy(() -> SensitivityMasker.mask(swapped, Set.of("pii"),
                SensitivityMasker.Strategy.DECRYPT, KEY))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("wrong key, wrong field, or tampered");
    }

    @Test
    void wrongKeyAndMalformedEnvelopeFailLoudly() {
        MaskerDoc sealed = (MaskerDoc) SensitivityMasker.mask(doc(), Set.of("pii"),
                SensitivityMasker.Strategy.ENCRYPT, KEY).message();
        byte[] otherKey = "fedcba9876543210fedcba9876543210".getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> SensitivityMasker.mask(sealed, Set.of("pii"),
                SensitivityMasker.Strategy.DECRYPT, otherKey))
                .isInstanceOf(IllegalArgumentException.class);

        // A value that was never encrypted (no envelope) is refused, not garbled.
        MaskerDoc unencrypted = doc().toBuilder()
                .setEmail(Base64.getEncoder().encodeToString("just text".getBytes(
                        StandardCharsets.UTF_8)))
                .build();
        assertThatThrownBy(() -> SensitivityMasker.mask(unencrypted, Set.of("pii"),
                SensitivityMasker.Strategy.DECRYPT, KEY))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("envelope");
    }

    @Test
    void versionByteLeadsTheEnvelope() {
        MaskerDoc sealed = (MaskerDoc) SensitivityMasker.mask(doc(), Set.of("secret"),
                SensitivityMasker.Strategy.ENCRYPT, KEY).message();
        assertThat(sealed.getToken().byteAt(0)).isEqualTo((byte) 1);
    }

    private static MaskerDoc packed() {
        SecretNote note = SecretNote.newBuilder().setBody("hidden").setLabel("keep").build();
        return MaskerDoc.newBuilder()
                .setEnvelope(Any.pack(note))
                .addEnvelopes(Any.pack(
                        SecretNote.newBuilder().setBody("listed").setLabel("open").build()))
                .putKeyedEnvelopes("k", Any.pack(
                        SecretNote.newBuilder().setBody("keyed").setLabel("open").build()))
                .build();
    }

    /** A classed field does not stop being sensitive because someone packed it in an Any. */
    @Test
    void redactReachesInsidePackedPayloads() throws Exception {
        SensitivityMasker.MaskResult result = SensitivityMasker.mask(packed(), Set.of("pii"),
                SensitivityMasker.Strategy.REDACT);
        MaskerDoc masked = (MaskerDoc) result.message();

        assertThat(masked.getEnvelope().unpack(SecretNote.class).getBody()).isEqualTo("***");
        assertThat(masked.getEnvelopes(0).unpack(SecretNote.class).getBody()).isEqualTo("***");
        assertThat(masked.getKeyedEnvelopesOrThrow("k").unpack(SecretNote.class).getBody())
                .isEqualTo("***");
        // The unclassed sibling inside the payload survives, so this is masking and not just
        // clobbering the envelope.
        assertThat(masked.getEnvelope().unpack(SecretNote.class).getLabel()).isEqualTo("keep");
        assertThat(result.maskedPaths())
                .contains("envelope.body", "envelopes.body", "keyed_envelopes[k].body");
        assertThat(result.unresolvedPaths()).isEmpty();
        // The type URL still describes what is inside after the rewrite.
        assertThat(masked.getEnvelope().getTypeUrl())
                .isEqualTo(Any.pack(SecretNote.getDefaultInstance()).getTypeUrl());
    }

    @Test
    void maskedFieldSelectionRefusesUnknownNames() {
        MaskerDoc doc = packed();
        assertThatThrownBy(() -> SensitivityMasker.maskSelectedFields(doc, Set.of("pii"),
                SensitivityMasker.Strategy.REDACT, null, SensitivityMasker.importedTypes(doc),
                Set.of("enveloppe")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("enveloppe");
    }

    @Test
    void selectedRootAnyValueMasksThePayloadUsingItsTypeUrl() throws Exception {
        Any any = packed().getEnvelope();
        SensitivityMasker.MaskResult result = SensitivityMasker.maskSelectedFields(any, Set.of("pii"),
                SensitivityMasker.Strategy.REDACT, null, SensitivityMasker.importedTypes(packed()),
                Set.of("value"));
        assertThat(result.unresolvedPaths()).isEmpty();
        assertThat(((Any) result.message()).unpack(SecretNote.class).getBody()).isEqualTo("***");
    }

    @Test
    void rootAnyBytesRequireATypeUrlOnlyWhenSelected() {
        Any untyped = packed().getEnvelope().toBuilder().clearTypeUrl().build();
        SensitivityMasker.MaskResult selected = SensitivityMasker.maskSelectedFields(untyped,
                Set.of("pii"), SensitivityMasker.Strategy.REDACT, null, null, Set.of("value"));
        assertThat(selected.unresolvedPaths()).containsExactly("value");
        SensitivityMasker.MaskResult excluded = SensitivityMasker.maskSelectedFields(untyped,
                Set.of("pii"), SensitivityMasker.Strategy.REDACT, null, null, Set.of("type_url"));
        assertThat(excluded.unresolvedPaths()).isEmpty();
        assertThat(SensitivityMasker.mask(Any.getDefaultInstance(), Set.of("pii"),
                SensitivityMasker.Strategy.REDACT).unresolvedPaths()).isEmpty();
    }

    @Test
    void selectingOnlyTheRootAnyTypeUrlDoesNotResolveThePayload() {
        Any any = packed().getEnvelope();
        SensitivityMasker.MaskResult result = SensitivityMasker.maskSelectedFields(any, Set.of("pii"),
                SensitivityMasker.Strategy.REDACT, null, name -> {
                    throw new AssertionError("Unexpected lookup for " + name);
                }, Set.of("type_url"));
        assertThat(result.message()).isEqualTo(any);
        assertThat(result.maskedPaths()).isEmpty();
        assertThat(result.unresolvedPaths()).isEmpty();
    }

    /** Repacking is not free: an untouched payload keeps its exact bytes. */
    @Test
    void aPayloadWithNothingClassedIsLeftByteForByte() {
        MaskerDoc doc = MaskerDoc.newBuilder()
                .setEnvelope(Any.pack(AnnotatedDoc.newBuilder()
                        .setDocId("d1").setTitle("public title").build()))
                .build();
        SensitivityMasker.MaskResult result = SensitivityMasker.mask(doc, Set.of("pii"),
                SensitivityMasker.Strategy.REDACT);

        assertThat(((MaskerDoc) result.message()).getEnvelope().getValue())
                .isEqualTo(doc.getEnvelope().getValue());
        assertThat(result.unresolvedPaths()).isEmpty();
    }

    /**
     * The one case the masker cannot honour: an unknown payload type. It must say so rather
     * than report a clean pass over bytes it never read.
     */
    @Test
    void anUnresolvablePayloadIsReportedInsteadOfSilentlyPassed() {
        MaskerDoc doc = MaskerDoc.newBuilder()
                .setEnvelope(Any.newBuilder()
                        .setTypeUrl("type.googleapis.com/nowhere.Unknown")
                        .setValue(ByteString.copyFromUtf8("opaque"))
                        .build())
                .build();
        SensitivityMasker.MaskResult result = SensitivityMasker.mask(doc, Set.of("pii"),
                SensitivityMasker.Strategy.REDACT);

        assertThat(result.unresolvedPaths()).containsExactly("envelope");
        assertThat(result.maskedPaths()).noneMatch(path -> path.startsWith("envelope"));
        assertThat(((MaskerDoc) result.message()).getEnvelope()).isEqualTo(doc.getEnvelope());
    }

    /** An explicit resolver sees payload types the message's own imports never reach. */
    @Test
    void anExplicitResolverOpensWhatImportsCannotReach() throws Exception {
        MaskerDoc doc = MaskerDoc.newBuilder()
                .setEnvelope(Any.newBuilder()
                        .setTypeUrl("type.googleapis.com/elsewhere.Note")
                        .setValue(SecretNote.newBuilder().setBody("hidden").build().toByteString())
                        .build())
                .build();
        assertThat(SensitivityMasker.mask(doc, Set.of("pii"),
                SensitivityMasker.Strategy.REDACT).unresolvedPaths()).containsExactly("envelope");

        SensitivityMasker.MaskResult result = SensitivityMasker.mask(doc, Set.of("pii"),
                SensitivityMasker.Strategy.REDACT, null,
                name -> name.equals("elsewhere.Note") ? SecretNote.getDescriptor() : null);

        assertThat(result.unresolvedPaths()).isEmpty();
        assertThat(SecretNote.parseFrom(((MaskerDoc) result.message()).getEnvelope().getValue())
                .getBody()).isEqualTo("***");
    }

    /** Sealing inside a payload binds to the payload's own field identity, so it reopens. */
    @Test
    void encryptAndDecryptRoundTripInsideAPackedPayload() throws Exception {
        MaskerDoc sealed = (MaskerDoc) SensitivityMasker.mask(packed(), Set.of("pii"),
                SensitivityMasker.Strategy.ENCRYPT, KEY).message();
        assertThat(sealed.getEnvelope().unpack(SecretNote.class).getBody())
                .isNotEqualTo("hidden");

        MaskerDoc opened = (MaskerDoc) SensitivityMasker.mask(sealed, Set.of("pii"),
                SensitivityMasker.Strategy.DECRYPT, KEY).message();
        assertThat(opened.getEnvelope().unpack(SecretNote.class).getBody()).isEqualTo("hidden");
    }

    @Test
    void redactReachesInsideNestedAnyPayloads() throws Exception {
        SecretNote note = SecretNote.newBuilder().setBody("hidden").setLabel("keep").build();
        MaskerDoc doc = MaskerDoc.newBuilder()
                .setEnvelope(Any.pack(Any.pack(note)))
                .build();

        SensitivityMasker.MaskResult result = SensitivityMasker.mask(doc, Set.of("pii"),
                SensitivityMasker.Strategy.REDACT);
        MaskerDoc masked = (MaskerDoc) result.message();

        assertThat(result.unresolvedPaths()).isEmpty();
        assertThat(result.maskedPaths()).contains("envelope.body");
        Any innerAny = masked.getEnvelope().unpack(Any.class);
        SecretNote maskedNote = innerAny.unpack(SecretNote.class);
        assertThat(maskedNote.getBody()).isEqualTo("***");
        assertThat(maskedNote.getLabel()).isEqualTo("keep");
    }

    @Test
    void importedTypesResolvesNestedMessageTypesInsideAny() throws Exception {
        DescriptorProtos.FieldOptions piiOptions = DescriptorProtos.FieldOptions.newBuilder()
                .setExtension(MetadataProto.field, FieldMeta.newBuilder().setSensitivity("pii").build())
                .build();
        DescriptorProtos.DescriptorProto innerProto = DescriptorProtos.DescriptorProto.newBuilder()
                .setName("Inner")
                .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                        .setName("secret")
                        .setNumber(1)
                        .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING)
                        .setOptions(piiOptions))
                .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                        .setName("public_label")
                        .setNumber(2)
                        .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING))
                .build();
        DescriptorProtos.DescriptorProto outerProto = DescriptorProtos.DescriptorProto.newBuilder()
                .setName("Outer")
                .addField(DescriptorProtos.FieldDescriptorProto.newBuilder()
                        .setName("envelope")
                        .setNumber(1)
                        .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".google.protobuf.Any"))
                .addNestedType(innerProto)
                .build();
        DescriptorProtos.FileDescriptorProto fileProto = DescriptorProtos.FileDescriptorProto.newBuilder()
                .setName("nested_any.proto")
                .setPackage("acme.nested.v1")
                .setSyntax("proto3")
                .addDependency(Any.getDescriptor().getFile().getFullName())
                .addMessageType(outerProto)
                .build();
        Descriptors.FileDescriptor file = Descriptors.FileDescriptor.buildFrom(
                fileProto, new Descriptors.FileDescriptor[]{Any.getDescriptor().getFile()});
        Descriptors.Descriptor outerDesc = file.findMessageTypeByName("Outer");
        Descriptors.Descriptor innerDesc = outerDesc.findNestedTypeByName("Inner");

        DynamicMessage innerMsg = DynamicMessage.newBuilder(innerDesc)
                .setField(innerDesc.findFieldByName("secret"), "top-secret")
                .setField(innerDesc.findFieldByName("public_label"), "visible")
                .build();
        Any packedInner = Any.newBuilder()
                .setTypeUrl("type.googleapis.com/" + innerDesc.getFullName())
                .setValue(innerMsg.toByteString())
                .build();
        DynamicMessage outerMsg = DynamicMessage.newBuilder(outerDesc)
                .setField(outerDesc.findFieldByName("envelope"), packedInner)
                .build();

        SensitivityMasker.MaskResult result = SensitivityMasker.mask(
                outerMsg, Set.of("pii"), SensitivityMasker.Strategy.REDACT);

        assertThat(result.unresolvedPaths()).isEmpty();
        assertThat(result.maskedPaths()).containsExactly("envelope.secret");
        Any maskedAny = (Any) result.message().getField(outerDesc.findFieldByName("envelope"));
        DynamicMessage maskedInner = DynamicMessage.parseFrom(innerDesc, maskedAny.getValue());
        assertThat(maskedInner.getField(innerDesc.findFieldByName("secret"))).isEqualTo("***");
        assertThat(maskedInner.getField(innerDesc.findFieldByName("public_label"))).isEqualTo("visible");
    }

    // #1018: masking preserves initialization. A strategy that would clear a proto2
    // required field cannot produce a valid message, so it fails with a typed error
    // naming the field instead of an UninitializedMessageException from build().

    @Test
    void removeOnAClassedTopLevelRequiredFieldIsRefusedNamingTheField() {
        RequiredDoc doc = RequiredDoc.newBuilder().setEmail("pat@example.com").build();
        assertThatThrownBy(() -> SensitivityMasker.mask(
                doc, Set.of("pii"), SensitivityMasker.Strategy.REMOVE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("email");
    }

    @Test
    void redactOnAClassedTopLevelRequiredStringStillMasks() {
        RequiredDoc doc = RequiredDoc.newBuilder().setEmail("pat@example.com").build();
        RequiredDoc masked = (RequiredDoc) SensitivityMasker.mask(
                doc, Set.of("pii"), SensitivityMasker.Strategy.REDACT).message();
        assertThat(masked.getEmail()).isEqualTo("***");
        assertThat(masked.isInitialized()).isTrue();
    }

    @Test
    void removeOnAClassedNestedRequiredFieldIsRefusedNamingTheField() {
        RequiredNestedHolder holder = RequiredNestedHolder.newBuilder()
                .setNested(RequiredNested.newBuilder().setSecret("s").setPin(7L).build())
                .build();
        assertThatThrownBy(() -> SensitivityMasker.mask(
                holder, Set.of("pii"), SensitivityMasker.Strategy.REMOVE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nested.secret");
    }

    @Test
    void redactOnAClassedRequiredNonTransformableFieldIsRefusedNamingTheField() {
        // pin is a required int64: REDACT cannot transform it and would have to clear
        // it, which no strategy may do to a required field.
        RequiredNestedHolder holder = RequiredNestedHolder.newBuilder()
                .setNested(RequiredNested.newBuilder().setSecret("s").setPin(7L).build())
                .build();
        assertThatThrownBy(() -> SensitivityMasker.mask(
                holder, Set.of("pii"), SensitivityMasker.Strategy.REDACT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nested.pin");
    }

    @Test
    void removeOnAClassedRequiredFieldInsideAnyIsRefusedNamingTheField() {
        RequiredNestedHolder holder = RequiredNestedHolder.newBuilder()
                .setEnvelope(Any.pack(RequiredDoc.newBuilder()
                        .setEmail("pat@example.com").build()))
                .build();
        assertThatThrownBy(() -> SensitivityMasker.mask(
                holder, Set.of("pii"), SensitivityMasker.Strategy.REMOVE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("email");
    }
}
