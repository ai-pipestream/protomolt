package ai.protomolt.proto.acquire.gather;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.sources.ImportMap;
import ai.protomolt.proto.sources.ImportMapException;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ImportMapProtoGathererTest {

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
            message Concept {
              string iri = 1;
              string label = 2;
            }
            """;

    private static final String TAXONOMY_PROTO = """
            syntax = "proto3";
            package example.ontology.v1;
            import "https://schemas.example.org/v1/concept.proto";
            message TaxonomyNode {
              Concept primary = 1;
              repeated Concept parents = 2;
            }
            """;

    private static final String INVOICE_PROTO = """
            syntax = "proto3";
            package acme.billing.v1;
            import "acme/common/v1/money.proto";
            import "https://schemas.example.org/v1/taxonomy.proto";
            import "google/protobuf/timestamp.proto";
            message Invoice {
              string invoice_id = 1;
              acme.common.v1.Money amount = 2;
              example.ontology.v1.TaxonomyNode category = 3;
              google.protobuf.Timestamp issued_at = 4;
            }
            """;

    @TempDir
    Path tempDir;

    @Test
    void gathersAndCompilesTransitiveProtoAndIriImportsOfflineWithZeroFallbackCalls()
            throws Exception {
        Path appProtoRoot = Files.createDirectories(tempDir.resolve("app/src/main/proto"));
        writeUtf8(appProtoRoot.resolve("acme/billing/v1/invoice.proto"), INVOICE_PROTO);

        Path offlineBundle = Files.createDirectories(tempDir.resolve("offline-bundle"));
        Path currencyFile = writeUtf8(offlineBundle.resolve("acme/currency.proto"), CURRENCY_PROTO);
        Path moneyFile = writeUtf8(offlineBundle.resolve("acme/money.proto"), MONEY_PROTO);
        Path conceptFile = writeUtf8(offlineBundle.resolve("ontology/concept.proto"), CONCEPT_PROTO);
        Path taxonomyFile = writeUtf8(offlineBundle.resolve("ontology/taxonomy.proto"), TAXONOMY_PROTO);

        Path mapFile = writeUtf8(offlineBundle.resolve("import-map.json"), """
                {
                  "imports": {
                    "acme/common/v1/currency.proto": {
                      "path": "acme/currency.proto",
                      "sha256": "%s"
                    },
                    "acme/common/v1/money.proto": {
                      "path": "acme/money.proto",
                      "sha256": "%s"
                    },
                    "https://schemas.example.org/v1/concept.proto": {
                      "path": "ontology/concept.proto",
                      "sha256": "%s"
                    },
                    "https://schemas.example.org/v1/taxonomy.proto": {
                      "path": "ontology/taxonomy.proto",
                      "sha256": "%s"
                    }
                  }
                }
                """.formatted(
                sha256(currencyFile),
                sha256(moneyFile),
                sha256(conceptFile),
                sha256(taxonomyFile)));

        AtomicInteger fallbackCalls = new AtomicInteger();
        ProtoGatherer networkDisabledFallback = failingOfflineFallback(fallbackCalls);
        FilesystemProtoGatherer localPrimary = FilesystemProtoGatherer.builder()
                .root(appProtoRoot)
                .build();
        ImportMap importMap = ImportMap.load(mapFile, offlineBundle);

        try (GatheringDescriptorLoader loader = GatheringDescriptorLoader.withImportMap(
                localPrimary, importMap, networkDisabledFallback)) {
            assertThat(loader.isAvailable()).isTrue();

            DescriptorRegistry registry = DescriptorRegistry.create();
            registry.addLoader(loader);

            Descriptor invoice = registry.findDescriptorByFullName("acme.billing.v1.Invoice");
            assertThat(invoice).isNotNull();
            assertThat(invoice.findFieldByName("amount").getMessageType().getFullName())
                    .isEqualTo("acme.common.v1.Money");
            assertThat(invoice.findFieldByName("category").getMessageType().getFullName())
                    .isEqualTo("example.ontology.v1.TaxonomyNode");

            Descriptor concept = registry.findDescriptorByFullName("example.ontology.v1.Concept");
            assertThat(concept).isNotNull();
            assertThat(loader.loadDescriptor(TAXONOMY_IRI)).isNotNull();

            List<FileDescriptor> loadedFiles = loader.loadDescriptors();
            assertThat(loadedFiles)
                    .extracting(FileDescriptor::getName)
                    .containsExactly(
                            "acme/billing/v1/invoice.proto",
                            MONEY_KEY,
                             TAXONOMY_IRI,
                            CURRENCY_KEY,
                            CONCEPT_IRI);

            DynamicMessage built = DynamicMessage.newBuilder(invoice)
                    .setField(invoice.findFieldByName("invoice_id"), "inv-42")
                    .build();
            assertThat(DynamicMessage.parseFrom(invoice, built.toByteArray())
                    .getField(invoice.findFieldByName("invoice_id")))
                    .isEqualTo("inv-42");

            assertThat(fallbackCalls.get())
                    .as("Fallback gatherer must receive zero calls when all imports are mapped")
                    .isZero();
        }
    }

    @Test
    void standaloneImportMapWithFailingFallbackResolvesOfflineAndProducesIdenticalDescriptorBytes()
            throws Exception {
        Path bundle = Files.createDirectories(tempDir.resolve("standalone"));
        Path currencyFile = writeUtf8(bundle.resolve("v/currency.proto"), CURRENCY_PROTO);
        Path moneyFile = writeUtf8(bundle.resolve("v/money.proto"), MONEY_PROTO);
        Path conceptFile = writeUtf8(bundle.resolve("v/concept.proto"), CONCEPT_PROTO);
        Path taxonomyFile = writeUtf8(bundle.resolve("v/taxonomy.proto"), TAXONOMY_PROTO);
        Path invoiceFile = writeUtf8(bundle.resolve("v/invoice.proto"), INVOICE_PROTO);

        Path mapFile = writeUtf8(bundle.resolve("import-map.json"), """
                {
                  "imports": {
                    "acme/billing/v1/invoice.proto": {
                      "path": "v/invoice.proto",
                      "sha256": "%s"
                    },
                    "acme/common/v1/money.proto": {
                      "path": "v/money.proto",
                      "sha256": "%s"
                    },
                    "acme/common/v1/currency.proto": {
                      "path": "v/currency.proto",
                      "sha256": "%s"
                    },
                    "https://schemas.example.org/v1/taxonomy.proto": {
                      "path": "v/taxonomy.proto",
                      "sha256": "%s"
                    },
                    "https://schemas.example.org/v1/concept.proto": {
                      "path": "v/concept.proto",
                      "sha256": "%s"
                    }
                  }
                }
                """.formatted(
                sha256(invoiceFile),
                sha256(moneyFile),
                sha256(currencyFile),
                sha256(taxonomyFile),
                sha256(conceptFile)));

        AtomicInteger fallbackCalls = new AtomicInteger();
        ProtoGatherer failingFallback = failingOfflineFallback(fallbackCalls);

        byte[] runOne;
        try (GatheringDescriptorLoader loaderOne = new GatheringDescriptorLoader(
                ImportMapProtoGatherer.withFallback(
                        ImportMap.load(mapFile, bundle), failingFallback))) {
            runOne = loaderOne.loadDescriptorSet().toByteArray();
            loaderOne.refresh();
            assertThat(loaderOne.loadDescriptorSet().toByteArray()).isEqualTo(runOne);
        }

        byte[] runTwo;
        try (GatheringDescriptorLoader loaderTwo = GatheringDescriptorLoader.fromImportMap(
                ImportMap.load(mapFile, bundle))) {
            runTwo = loaderTwo.loadDescriptorSet().toByteArray();
        }

        assertThat(runOne).isNotEmpty().isEqualTo(runTwo);
        assertThat(fallbackCalls.get()).isZero();
    }

    @Test
    void missingMappedFileFailsClosedWithoutTouchingFallbackGatherer() throws Exception {
        Path appRoot = Files.createDirectories(tempDir.resolve("missing-app"));
        writeUtf8(appRoot.resolve("acme/billing/v1/invoice.proto"), INVOICE_PROTO);

        Path bundle = Files.createDirectories(tempDir.resolve("missing-bundle"));
        ImportMap brokenMap = ImportMap.parse("""
                {
                  "imports": {
                    "acme/common/v1/money.proto": {
                      "path": "absent/money.proto"
                    },
                    "https://schemas.example.org/v1/taxonomy.proto": {
                      "path": "absent/taxonomy.proto"
                    }
                  }
                }
                """, bundle, bundle);

        AtomicInteger fallbackCalls = new AtomicInteger();
        ProtoGatherer fallback = failingOfflineFallback(fallbackCalls);
        ImportMapProtoGatherer gatherer = ImportMapProtoGatherer.builder()
                .source(FilesystemProtoGatherer.builder().root(appRoot).build())
                .importMap(brokenMap)
                .fallback(fallback)
                .build();

        assertThatThrownBy(gatherer::gather)
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining(MONEY_KEY);
        assertThat(fallbackCalls.get()).isZero();

        try (GatheringDescriptorLoader loader = new GatheringDescriptorLoader(gatherer)) {
            DescriptorRegistry registry = DescriptorRegistry.create();
            registry.addLoader(loader);

            assertThatThrownBy(() -> registry.findDescriptorByFullName("acme.billing.v1.Invoice"))
                    .isInstanceOf(ImportMapException.class)
                    .hasMessageContaining(MONEY_KEY);
        }
        assertThat(fallbackCalls.get()).isZero();
    }

    @Test
    void tamperedMappedFileFailsClosedWithoutTouchingFallbackGatherer() throws Exception {
        Path appRoot = Files.createDirectories(tempDir.resolve("tamper-app"));
        writeUtf8(appRoot.resolve("app.proto"), """
                syntax = "proto3";
                package app;
                import "acme/common/v1/currency.proto";
                message Entry { acme.common.v1.CurrencyCode currency = 1; }
                """);

        Path bundle = Files.createDirectories(tempDir.resolve("tamper-bundle"));
        Path currencyFile = writeUtf8(bundle.resolve("currency.proto"), CURRENCY_PROTO);
        String expectedSha = sha256(currencyFile);

        ImportMap lockedMap = ImportMap.parse("""
                {
                  "imports": {
                    "acme/common/v1/currency.proto": {
                      "path": "currency.proto",
                      "sha256": "%s"
                    }
                  }
                }
                """.formatted(expectedSha), bundle, bundle);

        String tampered = CURRENCY_PROTO + "\n// tampered\n";
        writeUtf8(currencyFile, tampered);
        String actualSha = ImportMap.sha256Hex(tampered.getBytes(StandardCharsets.UTF_8));

        AtomicInteger fallbackCalls = new AtomicInteger();
        ProtoGatherer fallback = failingOfflineFallback(fallbackCalls);

        try (GatheringDescriptorLoader loader = GatheringDescriptorLoader.withImportMap(
                FilesystemProtoGatherer.builder().root(appRoot).build(),
                lockedMap,
                fallback)) {
            assertThatThrownBy(loader::loadDescriptors)
                    .isInstanceOf(ImportMapException.class)
                    .hasMessageContaining(CURRENCY_KEY)
                    .hasMessageContaining(expectedSha)
                    .hasMessageContaining(actualSha);
        }
        assertThat(fallbackCalls.get()).isZero();
    }

    @Test
    void consultsFallbackOnlyForUnmappedImportsAndKeepsImportMapAuthoritative() throws Exception {
        Path appRoot = Files.createDirectories(tempDir.resolve("hybrid-app"));
        writeUtf8(appRoot.resolve("hybrid.proto"), """
                syntax = "proto3";
                package hybrid;
                import "acme/common/v1/money.proto";
                import "remote/audit/v1/event.proto";
                message HybridRecord {
                  acme.common.v1.Money amount = 1;
                  remote.audit.v1.AuditEvent audit = 2;
                }
                """);

        Path bundle = Files.createDirectories(tempDir.resolve("hybrid-bundle"));
        Path currencyFile = writeUtf8(bundle.resolve("currency.proto"), CURRENCY_PROTO);
        Path moneyFile = writeUtf8(bundle.resolve("money.proto"), MONEY_PROTO);
        Path mapFile = writeUtf8(bundle.resolve("import-map.json"), """
                {
                  "imports": {
                    "acme/common/v1/currency.proto": {
                      "path": "currency.proto",
                      "sha256": "%s"
                    },
                    "acme/common/v1/money.proto": {
                      "path": "money.proto",
                      "sha256": "%s"
                    }
                  }
                }
                """.formatted(sha256(currencyFile), sha256(moneyFile)));

        AtomicInteger fallbackCalls = new AtomicInteger();
        ProtoGatherer fallback = new ProtoGatherer() {
            @Override
            public ProtoSourceSet gather() {
                fallbackCalls.incrementAndGet();
                return ProtoSourceSet.builder()
                        // Stale copy of money.proto in remote repo must not override importMap.
                        .add(MONEY_KEY, """
                                syntax = "proto3";
                                package acme.common.v1;
                                message Money { string stale = 1; }
                                """, "remote:stale")
                        // Remote file itself imports mapped currency.proto.
                        .add("remote/audit/v1/event.proto", """
                                syntax = "proto3";
                                package remote.audit.v1;
                                import "acme/common/v1/currency.proto";
                                message AuditEvent {
                                  string actor = 1;
                                  acme.common.v1.CurrencyCode settlement_currency = 2;
                                }
                                """, "remote:audit")
                        .build();
            }

            @Override
            public String origin() {
                return "remote:test";
            }
        };

        ImportMapProtoGatherer gatherer = ImportMapProtoGatherer.builder()
                .source(FilesystemProtoGatherer.builder().root(appRoot).build())
                .importMap(mapFile, bundle)
                .fallback(fallback)
                .build();

        assertThat(gatherer.origin()).contains("import-map[");
        try (GatheringDescriptorLoader loader = new GatheringDescriptorLoader(gatherer)) {
            FileDescriptor hybrid = loader.loadDescriptor("hybrid.proto");
            assertThat(hybrid).isNotNull();
            Descriptor money = loader.loadDescriptor(MONEY_KEY).findMessageTypeByName("Money");
            assertThat(money.findFieldByName("units")).isNotNull();
            assertThat(money.findFieldByName("stale")).isNull();
            assertThat(fallbackCalls.get()).isEqualTo(1);
        }
    }

    private static ProtoGatherer failingOfflineFallback(AtomicInteger calls) {
        return new ProtoGatherer() {
            @Override
            public ProtoSourceSet gather() throws GatherException {
                calls.incrementAndGet();
                throw new GatherException("Network access is disabled in offline test");
            }

            @Override
            public String origin() {
                return "remote:network-disabled";
            }

            @Override
            public boolean isAvailable() {
                return false;
            }
        };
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
