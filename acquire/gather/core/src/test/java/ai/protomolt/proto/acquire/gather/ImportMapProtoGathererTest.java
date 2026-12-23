package ai.protomolt.proto.acquire.gather;

import ai.protomolt.proto.descriptors.DescriptorLoader.DescriptorLoadException;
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
        ImportMap importMap = ImportMap.load(mapFile);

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
                        ImportMap.load(mapFile), failingFallback))) {
            runOne = loaderOne.loadDescriptorSet().toByteArray();
            loaderOne.refresh();
            assertThat(loaderOne.loadDescriptorSet().toByteArray()).isEqualTo(runOne);
        }

        byte[] runTwo;
        try (GatheringDescriptorLoader loaderTwo = GatheringDescriptorLoader.fromImportMap(
                ImportMap.load(mapFile))) {
            runTwo = loaderTwo.loadDescriptorSet().toByteArray();
        }

        assertThat(runOne).isNotEmpty().isEqualTo(runTwo);
        assertThat(fallbackCalls.get()).isZero();
    }

    @Test
    void missingMappedFileWrapsImportMapExceptionInGatherAndDescriptorLoadException() throws Exception {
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
                """, bundle);

        AtomicInteger fallbackCalls = new AtomicInteger();
        ProtoGatherer fallback = failingOfflineFallback(fallbackCalls);
        ImportMapProtoGatherer gatherer = ImportMapProtoGatherer.builder()
                .source(FilesystemProtoGatherer.builder().root(appRoot).build())
                .importMap(brokenMap)
                .fallback(fallback)
                .build();

        assertThatThrownBy(gatherer::gather)
                .isInstanceOf(GatherException.class)
                .hasCauseInstanceOf(ImportMapException.class)
                .hasMessageContaining(MONEY_KEY);
        assertThat(fallbackCalls.get()).isZero();

        try (GatheringDescriptorLoader loader = GatheringDescriptorLoader.withImportMap(
                FilesystemProtoGatherer.builder().root(appRoot).build(),
                brokenMap,
                fallback)) {
            assertThatThrownBy(loader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(GatherException.class)
                    .satisfies(err -> {
                        assertThat(err.getCause().getCause()).isInstanceOf(ImportMapException.class);
                        assertThat(err.getCause().getCause().getMessage())
                                .contains(MONEY_KEY)
                                .contains("does not exist");
                    });

            DescriptorRegistry registry = DescriptorRegistry.create();
            assertThatThrownBy(() -> registry.loadFrom(loader))
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(GatherException.class)
                    .satisfies(err -> assertThat(err.getCause().getCause())
                            .isInstanceOf(ImportMapException.class));

            // DescriptorRegistry.findDescriptorByFullName catches DescriptorLoadException per SPI.
            registry.addLoader(loader);
            assertThat(registry.findDescriptorByFullName("acme.billing.v1.Invoice")).isNull();
        }

        try (GatheringDescriptorLoader standaloneLoader = GatheringDescriptorLoader.fromImportMap(brokenMap)) {
            assertThatThrownBy(standaloneLoader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(GatherException.class)
                    .satisfies(err -> assertThat(err.getCause().getCause())
                            .isInstanceOf(ImportMapException.class));
        }
        assertThat(fallbackCalls.get()).isZero();
    }

    @Test
    void tamperedMappedFileAndSymlinkRootEscapeSurfaceDescriptorLoadExceptionCauseChain() throws Exception {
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
                """.formatted(expectedSha), bundle);

        String tampered = CURRENCY_PROTO + "\n// tampered\n";
        writeUtf8(currencyFile, tampered);
        String actualSha = ImportMap.sha256Hex(tampered.getBytes(StandardCharsets.UTF_8));

        AtomicInteger fallbackCalls = new AtomicInteger();
        ProtoGatherer fallback = failingOfflineFallback(fallbackCalls);

        try (GatheringDescriptorLoader withLoader = GatheringDescriptorLoader.withImportMap(
                FilesystemProtoGatherer.builder().root(appRoot).build(),
                lockedMap,
                fallback)) {
            assertThatThrownBy(withLoader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(GatherException.class)
                    .satisfies(err -> {
                        assertThat(err.getCause().getCause()).isInstanceOf(ImportMapException.class);
                        assertThat(err.getCause().getCause().getMessage())
                                .contains(CURRENCY_KEY)
                                .contains(expectedSha)
                                .contains(actualSha);
                    });
        }

        try (GatheringDescriptorLoader fromLoader = GatheringDescriptorLoader.fromImportMap(lockedMap)) {
            assertThatThrownBy(fromLoader::loadDescriptorSet)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(GatherException.class)
                    .satisfies(err -> assertThat(err.getCause().getCause())
                            .isInstanceOf(ImportMapException.class));
        }

        // Symlink inside bundle pointing outside bundle fails default confinement at gather time.
        Path outside = writeUtf8(tempDir.resolve("outside-secret.proto"), CURRENCY_PROTO);
        Files.createSymbolicLink(bundle.resolve("escape-link.proto"), outside);
        ImportMap symlinkMap = ImportMap.parse("""
                {
                  "imports": {
                    "acme/common/v1/currency.proto": "escape-link.proto"
                  }
                }
                """, bundle);

        try (GatheringDescriptorLoader escapeWithLoader = GatheringDescriptorLoader.withImportMap(
                FilesystemProtoGatherer.builder().root(appRoot).build(),
                symlinkMap,
                fallback)) {
            assertThatThrownBy(escapeWithLoader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(GatherException.class)
                    .satisfies(err -> {
                        assertThat(err.getCause().getCause()).isInstanceOf(ImportMapException.class);
                        assertThat(err.getCause().getCause().getMessage())
                                .contains("escapes confined root");
                    });
        }

        try (GatheringDescriptorLoader escapeFromLoader = GatheringDescriptorLoader.fromImportMap(symlinkMap)) {
            assertThatThrownBy(escapeFromLoader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(GatherException.class)
                    .satisfies(err -> {
                        assertThat(err.getCause().getCause()).isInstanceOf(ImportMapException.class);
                        assertThat(err.getCause().getCause().getMessage())
                                .contains("escapes confined root");
                    });
        }
        assertThat(fallbackCalls.get()).isZero();
    }

    @Test
    void aFallbackFileCannotReachAMappedWellKnownFileWithoutItsLock() throws Exception {
        Files.writeString(tempDir.resolve("timestamp.proto"), "syntax = \"proto3\";\nmessage Tampered {}\n");
        ImportMap map = ImportMap.builder(tempDir)
                .put("google/protobuf/timestamp.proto", "timestamp.proto", "0".repeat(64))
                .build();
        ProtoGatherer primary = fixed("a.proto", "syntax = \"proto3\";\nimport \"b.proto\";\nmessage A {}\n");
        ProtoGatherer fallback = fixed("b.proto", """
                syntax = "proto3";
                import "google/protobuf/timestamp.proto";
                message B { google.protobuf.Timestamp t = 1; }
                """);
        ImportMapProtoGatherer gatherer = ImportMapProtoGatherer.builder()
                .importMap(map).source(primary).fallback(fallback).build();

        assertThatThrownBy(gatherer::gather)
                .isInstanceOf(GatherException.class)
                .hasCauseInstanceOf(ImportMapException.class);
        assertThatThrownBy(() -> new GatheringDescriptorLoader(gatherer).loadDescriptors())
                .isInstanceOf(DescriptorLoadException.class);
    }

    private static ProtoGatherer fixed(String path, String content) {
        return new ProtoGatherer() {
            @Override
            public ProtoSourceSet gather() {
                return ProtoSourceSet.builder().add(path, content, "test").build();
            }

            @Override
            public String origin() {
                return "test:" + path;
            }
        };
    }

    @Test
    void aFallbackFileCannotReachAMappedFileThroughABundledOneWithoutItsLock() throws Exception {
        writeUtf8(tempDir.resolve("descriptor.proto"), "syntax = \"proto2\";\npackage google.protobuf;\n");
        ImportMap map = ImportMap.builder(tempDir)
                .put("google/protobuf/descriptor.proto", "descriptor.proto", "0".repeat(64))
                .build();
        ProtoGatherer gatherer = ImportMapProtoGatherer.builder()
                .importMap(map)
                .source(fixed("primary.proto", "syntax = \"proto3\";\nimport \"extra.proto\";\n"))
                .fallback(fixed("extra.proto", "syntax = \"proto3\";\nimport \"wire/extensions.proto\";\n"))
                .build();

        assertThatThrownBy(gatherer::gather)
                .isInstanceOf(GatherException.class)
                .hasCauseInstanceOf(ImportMapException.class)
                .hasMessageContaining("SHA-256");
    }

    @Test
    void mergesOnlyNeededUnresolvedClosureFromFallbackAndEnforcesMappedTransitiveLocks()
            throws Exception {
        Path appRoot = Files.createDirectories(tempDir.resolve("closure-app"));
        writeUtf8(appRoot.resolve("app.proto"), """
                syntax = "proto3";
                package app.v1;
                import "unmapped/extra.proto";
                message AppRoot {
                  string primary_field = 1;
                  unmapped.v1.ExtraInfo extra = 2;
                }
                """);

        Path bundle = Files.createDirectories(tempDir.resolve("closure-bundle"));
        Path leafFile = writeUtf8(bundle.resolve("leaf.proto"), """
                syntax = "proto3";
                package mapped.v1;
                message Leaf {
                  string verified_leaf_id = 1;
                }
                """);
        Path mapFile = writeUtf8(bundle.resolve("import-map.json"), """
                {
                  "imports": {
                    "mapped/leaf.proto": {
                      "path": "leaf.proto",
                      "sha256": "%s"
                    }
                  }
                }
                """.formatted(sha256(leafFile)));

        AtomicInteger fallbackCalls = new AtomicInteger();
        ProtoGatherer fallback = closureFallbackGatherer(fallbackCalls);

        ImportMapProtoGatherer gatherer = ImportMapProtoGatherer.builder()
                .source(FilesystemProtoGatherer.builder().root(appRoot).build())
                .importMap(mapFile)
                .fallback(fallback)
                .build();

        assertThat(gatherer.origin()).contains("import-map[");
        try (GatheringDescriptorLoader loader = new GatheringDescriptorLoader(gatherer)) {
            List<FileDescriptor> loaded = loader.loadDescriptors();
            assertThat(loaded)
                    .extracting(FileDescriptor::getName)
                    .containsExactly("app.proto", "unmapped/extra.proto", "mapped/leaf.proto");

            Descriptor appRootDesc = loader.loadDescriptor("app.proto").findMessageTypeByName("AppRoot");
            assertThat(appRootDesc.findFieldByName("primary_field")).isNotNull();
            assertThat(appRootDesc.findFieldByName("conflicting_fallback_copy")).isNull();

            Descriptor leafDesc = loader.loadDescriptor("mapped/leaf.proto").findMessageTypeByName("Leaf");
            assertThat(leafDesc.findFieldByName("verified_leaf_id")).isNotNull();
            assertThat(leafDesc.findFieldByName("stale_unverified")).isNull();
            assertThat(fallbackCalls.get()).isEqualTo(1);

            // Tampering with mapped/leaf.proto (only reached via fallback's unmapped/extra.proto)
            // must fail closed on refresh rather than falling back to remote:stale-leaf.
            writeUtf8(leafFile, """
                    syntax = "proto3";
                    package mapped.v1;
                    message Leaf { string tampered = 1; }
                    """);
            loader.refresh();
            assertThatThrownBy(loader::loadDescriptors)
                    .isInstanceOf(DescriptorLoadException.class)
                    .hasCauseInstanceOf(GatherException.class)
                    .satisfies(err -> {
                        assertThat(err.getCause().getCause()).isInstanceOf(ImportMapException.class);
                        assertThat(err.getCause().getCause().getMessage())
                                .contains("mapped/leaf.proto");
                    });
        }
    }

    private static ProtoGatherer closureFallbackGatherer(AtomicInteger fallbackCalls) {
        return new ProtoGatherer() {
            @Override
            public ProtoSourceSet gather() {
                fallbackCalls.incrementAndGet();
                return ProtoSourceSet.builder()
                        .add("app.proto", """
                                syntax = "proto3";
                                package app.v1;
                                message AppRoot { string conflicting_fallback_copy = 99; }
                                """, "remote:conflicting-app")
                        .add("unrelated/noise.proto", """
                                syntax = "proto3";
                                package unrelated.v1;
                                import "nonexistent/broken.proto";
                                message Noise {}
                                """, "remote:unrelated")
                        .add("mapped/leaf.proto", """
                                syntax = "proto3";
                                package mapped.v1;
                                message Leaf { string stale_unverified = 1; }
                                """, "remote:stale-leaf")
                        .add("unmapped/extra.proto", """
                                syntax = "proto3";
                                package unmapped.v1;
                                import "mapped/leaf.proto";
                                import "google/protobuf/timestamp.proto";
                                message ExtraInfo {
                                  mapped.v1.Leaf leaf = 1;
                                  google.protobuf.Timestamp fetched_at = 2;
                                }
                                """, "remote:extra")
                        .build();
            }

            @Override
            public String origin() {
                return "remote:closure-test";
            }
        };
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
