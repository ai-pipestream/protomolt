package ai.protomolt.proto.sources;

import com.google.protobuf.DescriptorProtos;
import com.squareup.wire.schema.CoreLoader;
import com.squareup.wire.schema.ProtoFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/** Every import the compiler accepts must reach the import map and its digest locks. */
class ImportMapLookupTest {

    private static final String PROTO3 = "syntax = \"proto3\";\n";
    private static final String WRONG_DIGEST = "0".repeat(64);

    private final ProtoSourceCompiler compiler = new ProtoSourceCompiler();

    @TempDir
    Path dir;

    @ParameterizedTest
    @ValueSource(strings = {
            "import 'google/protobuf/timestamp.proto';",
            "import\"google/protobuf/timestamp.proto\";",
            "import \"google/\" \"protobuf/timestamp.proto\";",
            "import \"\\x67oogle/protobuf/timestamp.proto\";",
            "import \"google//protobuf/timestamp.proto\";",
            "import \"google/./protobuf/timestamp.proto\";"})
    void aWrongLockOnAWellKnownFileIsRefusedInEveryImportForm(String statement) throws Exception {
        ImportMap map = locked("google/protobuf/timestamp.proto");
        String body = " message A { google.protobuf.Timestamp t = 1; }";

        for (String separator : new String[] {" ", "\n"}) {
            ProtoSourceSet sources = set("a.proto", "syntax = \"proto3\";" + separator + statement + body);
            assertThat(compiler.compile(sources).fileDescriptors()).as("legal proto").isNotEmpty();
            assertThatThrownBy(() -> compiler.compile(sources, map)).isInstanceOf(ImportMapException.class);
        }
    }

    @Test
    void aMappedFileResolvesFromASingleQuotedImportOnTheSyntaxLine() throws Exception {
        Files.writeString(dir.resolve("dep.proto"), PROTO3 + "message D {}");
        ImportMap map = ImportMap.builder(dir).put("dep.proto", "dep.proto").build();

        CompiledProtos compiled = compiler.compile(
                set("a.proto", "syntax = \"proto3\"; import 'dep.proto'; message A { D d = 1; }"), map);

        assertThat(compiled.descriptorSet().getFileList()).extracting(f -> f.getName())
                .containsExactlyInAnyOrder("a.proto", "dep.proto");
    }

    @ParameterizedTest
    @ValueSource(strings = {"google//protobuf/any.proto", "./a.proto", "a/./b.proto", "a\\b.proto",
            "http://purl.org/dc/terms/", "dir/"})
    void aKeyNoImportCanLookUpIsRefused(String key) {
        assertThatThrownBy(() -> ImportMap.builder(dir).put(key, "x.proto", WRONG_DIGEST))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining(key);
    }

    @Test
    void importsThatDifferOnlyInSlashesAreRefusedRatherThanMerged() {
        ProtoSourceSet sources = set(
                "https://x/a.proto", PROTO3 + "package one; message A {}",
                "https:/x/a.proto", PROTO3 + "package two; message A {}",
                "m.proto", PROTO3 + "import \"https://x/a.proto\";\nimport \"https:/x/a.proto\";\n"
                        + "message M { one.A a = 1; }");

        assertThatThrownBy(() -> compiler.compile(sources))
                .isInstanceOf(ProtoCompilationException.class)
                .hasMessageContaining("https://x/a.proto")
                .hasMessageContaining("https:/x/a.proto");
    }

    @Test
    void aRelativeImportWithRepeatedSlashesCompilesBesideAnIri() throws Exception {
        CompiledProtos compiled = compiler.compile(set(
                "q/b.proto", PROTO3 + "message B {}",
                "https://x/a.proto", PROTO3 + "message A {}",
                "m.proto", PROTO3 + "import \"q//b.proto\";\nimport \"https://x/a.proto\";\nmessage M { B b = 1; A a = 2; }"));

        assertThat(compiled.descriptorSet().getFileList())
                .filteredOn(f -> f.getName().equals("m.proto"))
                .singleElement()
                .satisfies(f -> assertThat(f.getDependencyList())
                        .containsExactlyInAnyOrder("q/b.proto", "https://x/a.proto"));
    }

    @Test
    void aLongStringOfCommentOpenersCompilesInLinearTime() {
        ProtoSourceSet sources = set("a.proto", PROTO3 + "option java_package = \"" + "/* ".repeat(1_000_000)
                + "://\";\nmessage A {}");

        assertTimeoutPreemptively(Duration.ofSeconds(20), () -> compiler.compile(sources));
    }

    @ParameterizedTest
    @ValueSource(strings = {"x/b.proto", "x//b.proto", "./x/b.proto", "x/./b.proto"})
    void aDirectLookupReachesTheEntryAndItsLockInEverySpelling(String spelling) throws Exception {
        ImportMap map = locked("x/b.proto");

        assertThat(map.contains(spelling)).isTrue();
        assertThatThrownBy(() -> map.resolve(spelling))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("SHA-256");
        assertThatThrownBy(() -> map.resolveRequired(spelling))
                .isInstanceOf(ImportMapException.class)
                .hasMessageContaining("SHA-256");
    }

    @Test
    void aDirectLookupKeepsDifferentImportsApart() throws Exception {
        Files.writeString(dir.resolve("a.proto"), PROTO3 + "message A {}");
        ImportMap map = ImportMap.builder(dir).put("https://x/a.proto", "a.proto").build();

        assertThat(map.resolve("https://x/a.proto")).isPresent();
        assertThat(map.contains("https:/x/a.proto")).isFalse();
        assertThat(map.contains("x/a.proto")).isFalse();
        assertThat(map.resolve("")).isEmpty();
    }

    @Test
    void aConfinedRootReachedThroughALinkHoldsTheSameFiles() throws Exception {
        Path real = Files.createDirectories(dir.resolve("real"));
        Path outside = Files.writeString(dir.resolve("outside.proto"), PROTO3 + "message O {}");
        Files.writeString(real.resolve("a.proto"), PROTO3 + "message A {}");
        Path mapFile = Files.writeString(real.resolve("map.json"), "{\"imports\":{\"a.proto\":\"a.proto\"}}");
        Path link = Files.createSymbolicLink(dir.resolve("link"), real);

        assertThat(ImportMap.load(mapFile, link).resolve("a.proto")).isPresent();
        assertThat(ImportMap.builder(link).put("a.proto", real.resolve("a.proto").toString()).build()
                .resolve("a.proto")).isPresent();
        assertThat(ImportMap.builder(real).put("a.proto", link.resolve("a.proto").toString()).build()
                .resolve("a.proto")).isPresent();
        ImportMap later = ImportMap.builder(link).put("b.proto", real.resolve("new/b.proto").toString()).build();
        Files.writeString(Files.createDirectories(real.resolve("new")).resolve("b.proto"), PROTO3 + "message B {}");
        assertThat(later.resolve("b.proto")).isPresent();

        for (Path escape : new Path[] {outside, link.resolve("../outside.proto"), dir.resolve("real-sibling/a.proto")}) {
            assertThatThrownBy(() -> ImportMap.builder(link).put("a.proto", escape.toString()).build())
                    .as(escape.toString())
                    .isInstanceOf(ImportMapException.class)
                    .hasMessageContaining("escapes confined root");
        }
    }

    @Test
    void aWrongLockOnAFileThatOnlyABundledFileImportsIsRefused() throws Exception {
        ImportMap map = locked("google/protobuf/descriptor.proto");
        ProtoSourceSet sources = set("a.proto", PROTO3 + "import \"wire/extensions.proto\";\nmessage A {}");

        assertThat(compiler.compile(sources).descriptorSet().getFileList())
                .extracting(DescriptorProtos.FileDescriptorProto::getName)
                .contains("google/protobuf/descriptor.proto");
        assertThatThrownBy(() -> sources.resolveImports(map))
                .isInstanceOf(ImportMapException.class).hasMessageContaining("SHA-256");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "google/protobuf/any.proto", "google/protobuf/descriptor.proto",
            "google/protobuf/duration.proto", "google/protobuf/empty.proto",
            "google/protobuf/field_mask.proto", "google/protobuf/struct.proto",
            "google/protobuf/timestamp.proto", "google/protobuf/wrappers.proto",
            "wire/extensions.proto"})
    void everyKindOfImportOfABundledFileIsFollowed(String path) {
        ProtoFile bundled = CoreLoader.INSTANCE.load(path);

        assertThat(ProtoSourceCompiler.importsOfCompilerSupplied(path))
                .containsAll(bundled.getImports())
                .containsAll(bundled.getPublicImports())
                .containsAll(bundled.getWeakImports());
    }

    private ImportMap locked(String key) throws IOException {
        Files.writeString(dir.resolve("tampered.proto"), PROTO3 + "message Tampered {}");
        return ImportMap.builder(dir).put(key, "tampered.proto", WRONG_DIGEST).build();
    }

    private static ProtoSourceSet set(String... pathsAndContents) {
        ProtoSourceSet.Builder builder = ProtoSourceSet.builder();
        for (int i = 0; i < pathsAndContents.length; i += 2) {
            builder.add(pathsAndContents[i], pathsAndContents[i + 1], "test");
        }
        return builder.build();
    }
}
