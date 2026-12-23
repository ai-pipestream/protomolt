package ai.protomolt.proto.sources;

import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.ExtensionRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ImportMapTest {

    private static final String CURRENCY_KEY = "acme/common/v1/currency.proto";
    private static final String MONEY_KEY = "acme/common/v1/money.proto";
    private static final String CONCEPT_IRI = "https://schemas.example.org/v1/concept.proto";
    private static final String TAXONOMY_IRI = "https://schemas.example.org/v1/taxonomy.proto";

    private static final String CURRENCY_PROTO = """
            syntax = "proto3";
            package acme.common.v1;
            enum CurrencyCode {
              CURRENCY_CODE_UNSPECIFIED = 0;
              CURRENCY_CODE_USD = 1;
              CURRENCY_CODE_EUR = 2;
            }
            """;

    private static final String MONEY_PROTO = """
            syntax = "proto3";
            package acme.common.v1;
            import "acme/common/v1/currency.proto";
            message Money {
              CurrencyCode currency = 1;
              int64 units = 2;
            }
            """;

    private static final String CONCEPT_PROTO = """
            syntax = "proto3";
            package example.ontology.v1;
            import "google/protobuf/descriptor.proto";
            extend google.protobuf.FieldOptions {
              string ontology_term = 51234;
            }
            message Concept {
              string iri = 1;
              string pref_label = 2;
            }
            """;

    private static final String TAXONOMY_PROTO = """
            syntax = "proto3";
            package example.ontology.v1;
            import "https://schemas.example.org/v1/concept.proto";
            message TaxonomyNode {
              Concept root = 1;
              repeated Concept narrower = 2;
            }
            """;

    private static final String ORDER_PROTO = """
            syntax = "proto3";
            package acme.order.v1;
            import "acme/common/v1/money.proto";
            import "https://schemas.example.org/v1/taxonomy.proto";
            import "https://schemas.example.org/v1/concept.proto";
            import "google/protobuf/timestamp.proto";
            message Order {
              string order_id = 1 [(example.ontology.v1.ontology_term) = "urn:acme:term:order-id"];
              acme.common.v1.Money total = 2;
              example.ontology.v1.TaxonomyNode classification = 3;
              google.protobuf.Timestamp placed_at = 4;
            }
            """;

    @TempDir
    Path tempDir;

    @Test
    void loadsJsonAndCompilesTransitiveProtoAndIriImportsDeterministically() throws Exception {
        Path schemasDir = Files.createDirectories(tempDir.resolve("schemas"));
        Path currencyFile = writeUtf8(schemasDir.resolve("vendor/acme/currency.proto"), CURRENCY_PROTO);
        Path moneyFile = writeUtf8(schemasDir.resolve("vendor/acme/money.proto"), MONEY_PROTO);
        Path conceptFile = writeUtf8(schemasDir.resolve("vendor/ontology/concept.proto"), CONCEPT_PROTO);
        writeUtf8(schemasDir.resolve("vendor/ontology/taxonomy.proto"), TAXONOMY_PROTO);

        String json = """
                {
                  "imports": {
                    "acme/common/v1/currency.proto": {
                      "path": "vendor/acme/currency.proto",
                      "sha256": "%s"
                    },
                    "acme/common/v1/money.proto": {
                      "path": "vendor/acme/money.proto",
                      "sha256": "%s"
                    },
                    "https://schemas.example.org/v1/concept.proto": {
                      "path": "vendor/ontology/concept.proto",
                      "sha256": "%s"
                    },
                    "https://schemas.example.org/v1/taxonomy.proto": "vendor/ontology/taxonomy.proto"
                  }
                }
                """.formatted(
                sha256(currencyFile),
                sha256(moneyFile),
                sha256(conceptFile));

        Path mapFile = writeUtf8(schemasDir.resolve("import-map.json"), json);
        ImportMap importMap = ImportMap.load(mapFile);

        assertThat(importMap.isEmpty()).isFalse();
        assertThat(importMap.baseDir()).isEqualTo(schemasDir.toAbsolutePath().normalize());
        assertThat(importMap.confinedRoot()).contains(schemasDir.toAbsolutePath().normalize());
        assertThat(importMap.contains(CURRENCY_KEY)).isTrue();
        assertThat(importMap.contains(MONEY_KEY)).isTrue();
        assertThat(importMap.contains(CONCEPT_IRI)).isTrue();
        assertThat(importMap.contains(TAXONOMY_IRI)).isTrue();
        assertThat(importMap.resolveAll().paths())
                .containsExactly(CURRENCY_KEY, MONEY_KEY, CONCEPT_IRI, TAXONOMY_IRI);

        ProtoSourceSet rootOnly = ProtoSourceSet.builder()
                .add("acme/order/v1/order.proto", ORDER_PROTO, "test:order")
                .build();

        ProtoSourceCompiler compiler = new ProtoSourceCompiler();
        CompiledProtos first = compiler.compile(rootOnly, importMap);
        CompiledProtos second = new ProtoSourceCompiler().compile(
                rootOnly, ImportMap.load(mapFile, schemasDir));

        byte[] firstBytes = first.descriptorSet().toByteArray();
        byte[] secondBytes = second.descriptorSet().toByteArray();
        assertThat(firstBytes).isNotEmpty().isEqualTo(secondBytes);

        FileDescriptor orderFile = first.descriptorFor("acme/order/v1/order.proto").orElseThrow();
        Descriptor order = orderFile.findMessageTypeByName("Order");
        assertThat(order.findFieldByName("total").getMessageType().getFullName())
                .isEqualTo("acme.common.v1.Money");
        assertThat(order.findFieldByName("classification").getMessageType().getFullName())
                .isEqualTo("example.ontology.v1.TaxonomyNode");

        FileDescriptor conceptFd = first.descriptorFor(CONCEPT_IRI).orElseThrow();
        FieldDescriptor termExt = conceptFd.findExtensionByName("ontology_term");
        ExtensionRegistry extRegistry = ExtensionRegistry.newInstance();
        extRegistry.add(termExt);
        DynamicMessage parsedOptions = DynamicMessage.parseFrom(
                termExt.getContainingType(),
                order.findFieldByName("order_id").getOptions().toByteString(),
                extRegistry);
        assertThat(parsedOptions.getField(termExt)).isEqualTo("urn:acme:term:order-id");

        DynamicMessage msg = DynamicMessage.newBuilder(order)
                .setField(order.findFieldByName("order_id"), "ord-100")
                .build();
        assertThat(DynamicMessage.parseFrom(order, msg.toByteArray())
                .getField(order.findFieldByName("order_id")))
                .isEqualTo("ord-100");
    }

    @Test
    void missingMappedFileFailsClosedWithImportMapException() throws Exception {
        Path base = Files.createDirectories(tempDir.resolve("missing-case"));
        ImportMap importMap = ImportMap.parse("""
                {
                  "imports": {
                    "acme/common/v1/money.proto": {
                      "path": "vendor/does-not-exist.proto"
                    }
                  }
                }
                """, base);

        assertThatThrownBy(() -> importMap.resolve(MONEY_KEY))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining(MONEY_KEY)
                .hasMessageContaining("does not exist");

        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add("app.proto", """
                        syntax = "proto3";
                        import "acme/common/v1/money.proto";
                        message App {}
                        """, "test")
                .build();

        assertThatThrownBy(() -> new ProtoSourceCompiler().compile(sources, importMap))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining(MONEY_KEY);
    }

    @Test
    void tamperedFileFailsSha256LockNamingKeyExpectedAndActualDigest() throws Exception {
        Path base = Files.createDirectories(tempDir.resolve("tamper-case"));
        Path target = writeUtf8(base.resolve("vendor/currency.proto"), CURRENCY_PROTO);
        String expectedSha = sha256(target);

        ImportMap importMap = ImportMap.parse("""
                {
                  "imports": {
                    "acme/common/v1/currency.proto": {
                      "path": "vendor/currency.proto",
                      "sha256": "%s"
                    }
                  }
                }
                """.formatted(expectedSha), base);

        String tamperedContent = CURRENCY_PROTO + "\n// unauthorized edit\n";
        writeUtf8(target, tamperedContent);
        String actualSha = ImportMap.sha256Hex(tamperedContent.getBytes(StandardCharsets.UTF_8));
        assertThat(actualSha).isNotEqualTo(expectedSha);

        assertThatThrownBy(() -> importMap.resolve(CURRENCY_KEY))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining(CURRENCY_KEY)
                .hasMessageContaining(expectedSha)
                .hasMessageContaining(actualSha);

        ProtoSourceSet sources = ProtoSourceSet.builder()
                .add("use.proto", """
                        syntax = "proto3";
                        import "acme/common/v1/currency.proto";
                        message Use {}
                        """, "test")
                .build();

        assertThatThrownBy(() -> new ProtoSourceCompiler().compile(sources, importMap))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining(CURRENCY_KEY)
                .hasMessageContaining(expectedSha)
                .hasMessageContaining(actualSha);
    }

    @Test
    void rejectsLiteralUnpairedSurrogates() {
        for (char surrogate : new char[] {'\ud800', '\udc00'}) {
            String document = "{\"imports\": {\"unpaired" + surrogate + ".proto\": \"a.proto\"}}";
            assertThatThrownBy(() -> ImportMap.parse(document, tempDir))
                    .as("Expected failure for literal surrogate U+%04X", (int) surrogate)
                    .isInstanceOf(ImportMapException.class);
        }
    }

    @Test
    void rejectsMalformedJsonUnknownFieldsAndDuplicateKeys() {
        String[] invalidDocuments = {
                "",
                "   ",
                "[]",
                "\"imports\"",
                "{}",
                "{\"imports\": {}} trailing",
                "{\"imports\": {},}",
                "{\"imports\": {}, \"version\": 1}",
                "{\"unknown\": {}}",
                "{\"imports\": {}, \"imports\": {}}",
                "{\"imports\": []}",
                "{\"imports\": null}",
                "{\"imports\": {\"a.proto\": \"x.proto\",}}",
                "{\"imports\": {\"a.proto\": \"x.proto\", \"a.proto\": \"y.proto\"}}",
                "{\"imports\": {\"a.proto\": null}}",
                "{\"imports\": {\"a.proto\": 42}}",
                "{\"imports\": {\"a.proto\": []}}",
                "{\"imports\": {\"a.proto\": {}}}",
                "{\"imports\": {\"a.proto\": {\"path\": \"x.proto\", \"extra\": true}}}",
                "{\"imports\": {\"a.proto\": {\"path\": \"x.proto\", \"path\": \"y.proto\"}}}",
                "{\"imports\": {\"a.proto\": {\"path\": \"x.proto\", \"sha256\": null}}}",
                "{\"imports\": {\"a.proto\": {\"path\": 123}}}",
                "{\"imports\": {\"a.proto\": \"unterminated}}",
                "{\"imports\": {\"a.proto\": \"bad\\xescape.proto\"}}",
                "{\"imports\": {\"a.proto\": \"bad\\u12G4.proto\"}}",
                "{\"imports\": {\"a.proto\": \"unpaired\\uD800high.proto\"}}",
                "{\"imports\": {\"a.proto\": \"unpaired\\uDC00low.proto\"}}",
                "{\"imports\": {\"a.proto\": \"raw\nnewline.proto\"}}"
        };

        for (String doc : invalidDocuments) {
            assertThatThrownBy(() -> ImportMap.parse(doc, tempDir))
                    .as("Expected failure for JSON: %s", doc)
                    .isInstanceOf(ImportMapException.class);
        }
    }

    @Test
    void rejectsBlankKeysBlankPathsNulBytesAndInvalidSha256Hex() {
        String validSha = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        String upperSha = validSha.toUpperCase(Locale.ROOT);
        String shortSha = validSha.substring(0, 63);
        String longSha = validSha + "0";
        String nonHexSha = "g3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

        String[] invalidEntries = {
                "{\"imports\": {\"\": \"a.proto\"}}",
                "{\"imports\": {\"   \": \"a.proto\"}}",
                "{\"imports\": {\" a.proto\": \"a.proto\"}}",
                "{\"imports\": {\"a\\u0000b.proto\": \"a.proto\"}}",
                "{\"imports\": {\"a\\nb.proto\": \"a.proto\"}}",
                "{\"imports\": {\"a.proto\": \"\"}}",
                "{\"imports\": {\"a.proto\": \"   \"}}",
                "{\"imports\": {\"a.proto\": \"bad\\u0000path.proto\"}}",
                "{\"imports\": {\"a.proto\": {\"path\": \"a.proto\", \"sha256\": \"" + upperSha + "\"}}}",
                "{\"imports\": {\"a.proto\": {\"path\": \"a.proto\", \"sha256\": \"" + shortSha + "\"}}}",
                "{\"imports\": {\"a.proto\": {\"path\": \"a.proto\", \"sha256\": \"" + longSha + "\"}}}",
                "{\"imports\": {\"a.proto\": {\"path\": \"a.proto\", \"sha256\": \"" + nonHexSha + "\"}}}",
                "{\"imports\": {\"a.proto\": {\"path\": \"a.proto\", \"sha256\": \"sha256:" + validSha + "\"}}}"
        };

        for (String doc : invalidEntries) {
            assertThatThrownBy(() -> ImportMap.parse(doc, tempDir))
                    .as("Expected failure for entry JSON: %s", doc)
                    .isInstanceOf(ImportMapException.class);
        }

        assertThatThrownBy(() -> new ImportMapEntry("a.proto", tempDir.resolve("a.proto"), Optional.of(upperSha)))
                .isInstanceOf(ImportMapException.class);
    }

    @Test
    void confinesToBaseDirByDefaultAndRejectsNullConfinedRoot() throws Exception {
        Path confined = Files.createDirectories(tempDir.resolve("workspace/schemas"));
        Path outside = writeUtf8(tempDir.resolve("workspace/outside.proto"), CURRENCY_PROTO);
        Path insideTarget = writeUtf8(confined.resolve("real/currency.proto"), CURRENCY_PROTO);

        String relativeEscapeJson = """
                {
                  "imports": {
                    "acme/common/v1/currency.proto": "../outside.proto"
                  }
                }
                """;
        String passwdEscapeJson = """
                {
                  "imports": {
                    "acme/common/v1/currency.proto": "/etc/passwd"
                  }
                }
                """;

        assertThatThrownBy(() -> ImportMap.parse(relativeEscapeJson, confined))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("escapes confined root");
        assertThatThrownBy(() -> ImportMap.parse(passwdEscapeJson, confined))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("escapes confined root");

        Path escapeMapFile = writeUtf8(confined.resolve("escape-map.json"), relativeEscapeJson);
        assertThatThrownBy(() -> ImportMap.load(escapeMapFile))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("escapes confined root");

        Path passwdMapFile = writeUtf8(confined.resolve("passwd-map.json"), passwdEscapeJson);
        assertThatThrownBy(() -> ImportMap.load(passwdMapFile))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("escapes confined root");

        assertThatThrownBy(() -> ImportMap.parse("{\"imports\": {}}", confined, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("confinedRoot");
        assertThatThrownBy(() -> ImportMap.load(escapeMapFile, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("confinedRoot");
        assertThatThrownBy(() -> ImportMap.builder(confined).confinedRoot(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("confinedRoot");

        // Symlink inside baseDir pointing outside baseDir fails closed on resolve by default.
        Files.createSymbolicLink(confined.resolve("escape-link.proto"), outside);
        ImportMap symlinkEscapeMap = ImportMap.parse("""
                {
                  "imports": {
                    "acme/common/v1/currency.proto": "escape-link.proto"
                  }
                }
                """, confined);
        assertThatThrownBy(() -> symlinkEscapeMap.resolve(CURRENCY_KEY))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("escapes confined root");

        // Legitimate symlink remaining inside confinedRoot resolves cleanly.
        Files.createSymbolicLink(confined.resolve("in-root-link.proto"), insideTarget);
        ImportMap inRootSymlinkMap = ImportMap.builder(confined)
                .put(CURRENCY_KEY, "in-root-link.proto", sha256(insideTarget))
                .build();
        assertThat(inRootSymlinkMap.resolve(CURRENCY_KEY).orElseThrow().content())
                .isEqualTo(CURRENCY_PROTO);
    }

    @Test
    void explicitUnconfinedOptOutAllowsExternalRelativeAndAbsoluteTargets() throws Exception {
        Path mapDir = Files.createDirectories(tempDir.resolve("project/config"));
        Path sharedExternal = writeUtf8(tempDir.resolve("shared-cache/currency.proto"), CURRENCY_PROTO);
        Path absExternal = writeUtf8(tempDir.resolve("abs-vendor/money.proto"), MONEY_PROTO);

        Path mapFile = writeUtf8(mapDir.resolve("import-map.json"), """
                {
                  "imports": {
                    "acme/common/v1/currency.proto": {
                      "path": "../../shared-cache/currency.proto",
                      "sha256": "%s"
                    },
                    "acme/common/v1/money.proto": {
                      "path": "%s",
                      "sha256": "%s"
                    }
                  }
                }
                """.formatted(
                sha256(sharedExternal),
                absExternal.toAbsolutePath(),
                sha256(absExternal)));

        assertThatThrownBy(() -> ImportMap.load(mapFile))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("escapes confined root");

        ImportMap unconfinedFromFile = ImportMap.loadUnconfined(mapFile);
        assertThat(unconfinedFromFile.confinedRoot()).isEmpty();
        assertThat(unconfinedFromFile.resolveAll().paths())
                .containsExactly(CURRENCY_KEY, MONEY_KEY);

        ImportMap unconfinedFromBuilder = ImportMap.builder(mapDir)
                .unconfined()
                .put(CURRENCY_KEY, "../../shared-cache/currency.proto", sha256(sharedExternal))
                .build();
        assertThat(unconfinedFromBuilder.confinedRoot()).isEmpty();
        assertThat(unconfinedFromBuilder.resolve(CURRENCY_KEY).orElseThrow().content())
                .isEqualTo(CURRENCY_PROTO);
    }

    @Test
    void enforcesRegularFileMaxBytesStrictUtf8AndConflictException() throws Exception {
        Path base = Files.createDirectories(tempDir.resolve("guards"));
        Files.createDirectories(base.resolve("a-directory.proto"));
        writeUtf8(base.resolve("big.proto"), CURRENCY_PROTO);
        Path invalidUtf8 = base.resolve("binary.proto");
        Files.write(invalidUtf8, new byte[]{(byte) 0xFF, (byte) 0xFE, 0x00, 0x41});
        Path validCurrency = writeUtf8(base.resolve("currency.proto"), CURRENCY_PROTO);

        ImportMap dirMap = ImportMap.builder(base)
                .put("dir.proto", "a-directory.proto")
                .build();
        assertThatThrownBy(() -> dirMap.resolve("dir.proto"))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("not a regular file");

        assertThatThrownBy(() -> ImportMap.load(base.resolve("a-directory.proto")))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("not a regular file");
        assertThatThrownBy(() -> ImportMap.load(base.resolve("missing-map.json")))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("does not exist");

        ImportMap cappedMap = ImportMap.builder(base)
                .maxFileBytes(16L)
                .put("big.proto", "big.proto")
                .build();
        assertThatThrownBy(() -> cappedMap.resolve("big.proto"))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("exceeds maximum allowed size of 16 bytes");

        ImportMap badUtf8Map = ImportMap.builder(base)
                .put("binary.proto", "binary.proto")
                .build();
        assertThatThrownBy(() -> badUtf8Map.resolve("binary.proto"))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("not valid UTF-8");

        assertThat(cappedMap.resolve("unmapped.proto")).isEmpty();
        assertThatThrownBy(() -> cappedMap.resolveRequired("unmapped.proto"))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("not mapped");

        // Conflicting content between initial sources and importMap surfaces ProtoSourceConflictException.
        ImportMap conflictMap = ImportMap.builder(base)
                .put(CURRENCY_KEY, "currency.proto", sha256(validCurrency))
                .build();
        ProtoSourceSet conflictingInitial = ProtoSourceSet.builder()
                .add(CURRENCY_KEY, "syntax = \"proto3\"; package acme.common.v1; message Other {}", "caller")
                .build();
        assertThatThrownBy(() -> conflictingInitial.resolveImports(conflictMap))
                .isInstanceOf(ProtoSourceConflictException.class)
                .hasMessageContaining(CURRENCY_KEY);
        assertThatThrownBy(() -> new ProtoSourceCompiler().compile(conflictingInitial, conflictMap))
                .isInstanceOf(ProtoCompilationException.class)
                .hasCauseInstanceOf(ProtoSourceConflictException.class);

        FileDescriptorSet emptyCompiled = new ProtoSourceCompiler()
                .compile(ProtoSourceSet.empty(), ImportMap.empty())
                .descriptorSet();
        assertThat(emptyCompiled.getFileCount()).isZero();
    }

    private static Path writeUtf8(Path target, String content) throws IOException {
        Files.createDirectories(target.getParent());
        Files.writeString(target, content, StandardCharsets.UTF_8);
        return target;
    }

    private static String sha256(Path file) throws IOException {
        return ImportMap.sha256Hex(Files.readAllBytes(file));
    }
}
