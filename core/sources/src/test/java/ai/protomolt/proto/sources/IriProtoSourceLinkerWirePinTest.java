package ai.protomolt.proto.sources;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.ExtensionRegistry;
import com.squareup.wire.Syntax;
import com.squareup.wire.schema.CoreLoader;
import com.squareup.wire.schema.CoreLoaderKt;
import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.ProtoFile;
import com.squareup.wire.schema.Schema;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Constructor;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pins Wire internal schema parser and runtime loader contracts used by
 * {@link IriProtoSourceLinker} so any incompatible Wire upgrade fails loudly.
 */
class IriProtoSourceLinkerWirePinTest {

    private static final String BASE_IRI = "https://schemas.example.org/v1/base.proto";
    private static final String PUBLIC_IRI = "https://schemas.example.org/v1/public_reexport.proto";
    private static final String WEAK_IRI = "https://schemas.example.org/v1/weak_notes.proto";

    @Test
    void pinsProtoFileElementConstructorAndComponentPreservation() throws Exception {
        Constructor<ProtoFileElement> ctor = ProtoFileElement.class.getDeclaredConstructor(
                Location.class,
                String.class,
                Syntax.class,
                List.class,
                List.class,
                List.class,
                List.class,
                List.class,
                List.class,
                List.class);
        assertThat(ctor.getParameterCount()).isEqualTo(10);

        String protoText = """
                syntax = "proto3";
                package pin.example.v1;
                option java_package = "com.example.pin.v1";
                import "common/v1/plain.proto";
                import "https://schemas.example.org/v1/base.proto";
                import public "https://schemas.example.org/v1/public_reexport.proto";
                import weak "https://schemas.example.org/v1/weak_notes.proto";
                import "google/protobuf/descriptor.proto";

                extend google.protobuf.FieldOptions {
                  string pinned_tag = 51900;
                }

                message Item {
                  string id = 1;
                }

                service ItemService {
                  rpc GetItem (Item) returns (Item);
                }
                """;

        Location location = Location.get("/protos", "pin/v1/item.proto");
        ProtoFileElement rawParsed = ProtoParser.Companion.parse(location, protoText);
        ProtoFileElement restored = IriProtoSourceLinker.restoreAuthoredImports(rawParsed, protoText);

        assertThat(restored.getLocation()).isEqualTo(rawParsed.getLocation());
        assertThat(restored.getPackageName()).isEqualTo("pin.example.v1");
        assertThat(restored.getSyntax()).isEqualTo(Syntax.PROTO_3);
        assertThat(restored.getImports()).containsExactly(
                "common/v1/plain.proto",
                BASE_IRI,
                "google/protobuf/descriptor.proto");
        assertThat(restored.getPublicImports()).containsExactly(PUBLIC_IRI);
        assertThat(restored.getWeakImports()).containsExactly(WEAK_IRI);
        assertThat(restored.getTypes()).isEqualTo(rawParsed.getTypes()).hasSize(1);
        assertThat(restored.getServices()).isEqualTo(rawParsed.getServices()).hasSize(1);
        assertThat(restored.getExtendDeclarations()).isEqualTo(rawParsed.getExtendDeclarations()).hasSize(1);
        assertThat(restored.getOptions()).isEqualTo(rawParsed.getOptions()).hasSize(1);
    }

    @Test
    void pinsWireCoreLoaderContractsAndIriDetectionBoundary() {
        assertThat(CoreLoaderKt.isWireRuntimeProto("google/protobuf/descriptor.proto")).isTrue();
        assertThat(CoreLoaderKt.isWireRuntimeProto("google/protobuf/timestamp.proto")).isTrue();
        assertThat(CoreLoader.INSTANCE.load("google/protobuf/descriptor.proto")).isNotNull();
        assertThat(ProtoSourceCompiler.isCompilerSuppliedImport("google/protobuf/field_mask.proto"))
                .isTrue();
        assertThat(ProtoSourceCompiler.isCompilerSuppliedImport(BASE_IRI)).isFalse();

        // URL strings inside comments or option values must NOT route through IriProtoSourceLinker.
        ProtoSourceSet nonIriWithUrlsInCommentsAndOptions = ProtoSourceSet.builder()
                .add("app/v1/service.proto", """
                        syntax = "proto3";
                        package app.v1;
                        // Docs: https://docs.example.org/spec
                        import "google/protobuf/descriptor.proto";
                        extend google.protobuf.MessageOptions {
                          string doc_url = 51901;
                        }
                        message Ping {
                          option (app.v1.doc_url) = "https://docs.example.org/ping";
                          string payload = 1;
                        }
                        """, "test")
                .build();
        assertThat(IriProtoSourceLinker.requiresIriResolution(nonIriWithUrlsInCommentsAndOptions))
                .isFalse();

        ProtoSourceSet iriImportSet = ProtoSourceSet.builder()
                .add("app/v1/use_iri.proto", """
                        syntax = "proto3";
                        import "https://schemas.example.org/v1/base.proto";
                        message UseIri {}
                        """, "test")
                .build();
        assertThat(IriProtoSourceLinker.requiresIriResolution(iriImportSet)).isTrue();

        ProtoSourceSet iriPathOnlySet = ProtoSourceSet.builder()
                .add(BASE_IRI, """
                        syntax = "proto3";
                        message BaseOnly {}
                        """, "test")
                .build();
        assertThat(IriProtoSourceLinker.requiresIriResolution(iriPathOnlySet)).isTrue();
    }

    @Test
    void compilesRegularPublicAndWeakIriImportsWithCustomExtensions() throws Exception {
        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add(BASE_IRI, """
                        syntax = "proto3";
                        package example.iri.v1;
                        import "google/protobuf/descriptor.proto";
                        extend google.protobuf.FieldOptions {
                          string iri_term = 51910;
                        }
                        message SharedTerm {
                          string code = 1;
                        }
                        """, "test:base")
                .add(PUBLIC_IRI, """
                        syntax = "proto3";
                        package example.iri.v1;
                        import public "https://schemas.example.org/v1/base.proto";
                        message PublicEnvelope {
                          SharedTerm term = 1;
                        }
                        """, "test:public")
                .add(WEAK_IRI, """
                        syntax = "proto3";
                        package example.iri.v1;
                        message WeakNote {
                          string text = 1;
                        }
                        """, "test:weak")
                .add("consumer/v1/record.proto", """
                        syntax = "proto3";
                        package consumer.v1;
                        import "https://schemas.example.org/v1/public_reexport.proto";
                        import weak "https://schemas.example.org/v1/weak_notes.proto";
                        import weak "https://schemas.example.org/v1/optional_absent_weak.proto";
                        message ConsumerRecord {
                          // SharedTerm is visible through PUBLIC_IRI's import public of BASE_IRI.
                          example.iri.v1.SharedTerm direct_via_public = 1
                              [(example.iri.v1.iri_term) = "urn:example:record-term"];
                          example.iri.v1.PublicEnvelope envelope = 2;
                        }
                        """, "test:consumer")
                .build();

        Schema linkedSchema = IriProtoSourceLinker.link(sources, false);
        ProtoFile linkedConsumer = linkedSchema.protoFile("consumer/v1/record.proto");
        assertThat(linkedConsumer).isNotNull();
        assertThat(linkedConsumer.getImports()).containsExactly(PUBLIC_IRI);
        assertThat(linkedConsumer.getWeakImports()).containsExactly(
                WEAK_IRI,
                "https://schemas.example.org/v1/optional_absent_weak.proto");
        ProtoFile linkedPublic = linkedSchema.protoFile(PUBLIC_IRI);
        assertThat(linkedPublic).isNotNull();
        assertThat(linkedPublic.getPublicImports()).containsExactly(BASE_IRI);

        CompiledProtos compiled = new ProtoSourceCompiler().compile(sources);

        FileDescriptor publicFd = compiled.descriptorFor(PUBLIC_IRI).orElseThrow();
        assertThat(publicFd.getPublicDependencies())
                .extracting(FileDescriptor::getName)
                .containsExactly(BASE_IRI);

        FileDescriptor baseFd = compiled.descriptorFor(BASE_IRI).orElseThrow();
        FieldDescriptor ext = baseFd.findExtensionByName("iri_term");
        ExtensionRegistry registry = ExtensionRegistry.newInstance();
        registry.add(ext);

        FileDescriptor consumerFd = compiled.descriptorFor("consumer/v1/record.proto").orElseThrow();
        Descriptor recordDesc = consumerFd.findMessageTypeByName("ConsumerRecord");
        FieldDescriptor termField = recordDesc.findFieldByName("direct_via_public");
        assertThat(termField.getMessageType().getFullName())
                .isEqualTo("example.iri.v1.SharedTerm");

        DynamicMessage fieldOpts = DynamicMessage.parseFrom(
                ext.getContainingType(),
                termField.getOptions().toByteString(),
                registry);
        assertThat(fieldOpts.getField(ext)).isEqualTo("urn:example:record-term");
    }

    @Test
    void compilesAnIriImportHoweverItIsSpelled() throws Exception {
        for (String spelling : List.of(
                "\"https:\" \"//schemas.example.org/v1/base.proto\"",
                "'https:/' /* split */ \"/schemas.example.org/v1/base.proto\"",
                "\"https:\\x2f\\x2fschemas.example.org/v1/base.proto\"",
                "\"https\\072//schemas.example.org/v1/base.proto\"")) {
            CompiledProtos compiled = new ProtoSourceCompiler().compile(
                    consumerOf(BASE_IRI, spelling));

            assertThat(compiled.descriptorFor("consumer.proto").orElseThrow().getDependencies())
                    .as(spelling).extracting(FileDescriptor::getName).containsExactly(BASE_IRI);
        }
    }

    @Test
    void compilesAnIriWithAnEmptyPathSegment() throws Exception {
        String iri = "https://schemas.example.org//v1//base.proto";

        CompiledProtos compiled = new ProtoSourceCompiler().compile(
                consumerOf(iri, "\"" + iri + "\""));

        assertThat(compiled.descriptorFor("consumer.proto").orElseThrow().getDependencies())
                .extracting(FileDescriptor::getName).containsExactly(iri);
    }

    private static ProtoSourceSet consumerOf(String path, String importLiteral) {
        return ProtoSourceSet.builder()
                .add("consumer.proto", "syntax = \"proto3\"; import " + importLiteral
                        + "; message Consumer { Base base = 1; }", "test:consumer")
                .add(path, "syntax = \"proto3\"; message Base {}", "test:base")
                .build();
    }

    @Test
    void rejectsUnsafePathsInIriLinkerMode() {
        List<String> unsafeKeys = Arrays.asList(
                "../escape.proto",
                "/absolute/path.proto",
                "trailing/slash/",
                "back\\slash.proto",
                "https://../escape.proto",
                "https://schemas.example.org/v1/../escape.proto",
                "https:///missing-authority.proto",
                "https://schemas.example.org//../escape.proto",
                "relative//empty.proto",
                "1badscheme://schemas.example.org/v1/a.proto");

        ProtoSourceCompiler compiler = new ProtoSourceCompiler();
        for (String unsafeKey : unsafeKeys) {
            ProtoSourceSet set = ProtoSourceSet.builder()
                    .add(BASE_IRI, "syntax = \"proto3\"; message Base {}", "test:base")
                    .add(unsafeKey, "syntax = \"proto3\"; message Bad {}", "test:unsafe")
                    .build();
            assertThatThrownBy(() -> compiler.compile(set))
                    .as("Expected rejection for unsafe key: %s", unsafeKey)
                    .isInstanceOf(ProtoCompilationException.class)
                    .hasMessageContaining("Unsafe source path");
        }
    }
}
