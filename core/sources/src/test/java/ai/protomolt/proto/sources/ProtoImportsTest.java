package ai.protomolt.proto.sources;

import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class ProtoImportsTest {

    @Test
    void parsesPlainPublicAndWeakImports() {
        String proto = """
                syntax = "proto3";
                import "a/one.proto";
                import public "b/two.proto";
                import weak "c/three.proto";
                message M {}
                """;
        assertThat(ProtoImports.of(proto))
                .containsExactly("a/one.proto", "b/two.proto", "c/three.proto");
    }

    @Test
    void ignoresCommentedOutImports() {
        String proto = """
                syntax = "proto3";
                // import "commented/line.proto";
                /* import "commented/block.proto"; */
                import "real.proto";
                """;
        assertThat(ProtoImports.of(proto)).containsExactly("real.proto");
    }

    @Test
    void ignoresImportsBuriedInMultiLineBlockComments() {
        String proto = """
                /*
                 import "hidden.proto";
                 */
                import "real.proto";
                """;
        assertThat(ProtoImports.of(proto)).containsExactly("real.proto");
    }

    @Test
    void returnsEmptyForNoImports() {
        assertThat(ProtoImports.of("syntax = \"proto3\";\nmessage M {}")).isEmpty();
    }

    @Test
    void toleratesLeadingWhitespaceAndTabs() {
        String proto = """
                syntax = "proto3";
                    import "indented.proto";
                \timport "tabbed.proto";
                """;
        assertThat(ProtoImports.of(proto))
                .containsExactly("indented.proto", "tabbed.proto");
    }

    @Test
    void toleratesCrLfLineEndings() {
        String proto = "syntax = \"proto3\";\r\nimport \"crlf.proto\";\r\nmessage M {}\r\n";
        assertThat(ProtoImports.of(proto)).containsExactly("crlf.proto");
    }

    @Test
    void toleratesCommentsBetweenTheKeywordAndThePath() {
        // Comment stripping runs before the import scan, so a comment in the middle of an
        // import statement collapses to whitespace and the import is still found; the scan's
        // whitespace even spans the line break a trailing line comment leaves behind.
        String proto = """
                syntax = "proto3";
                import /* inline */ "mid.proto";
                import // trailing
                    "next-line.proto";
                """;
        assertThat(ProtoImports.of(proto)).containsExactly("mid.proto", "next-line.proto");
    }

    @Test
    void preservesDuplicatesInDeclarationOrder() {
        String proto = """
                syntax = "proto3";
                import "b.proto";
                import "a.proto";
                import "b.proto";
                """;
        assertThat(ProtoImports.of(proto)).containsExactly("b.proto", "a.proto", "b.proto");
    }

    @Test
    void requiresATerminatingSemicolon() {
        String proto = """
                syntax = "proto3";
                import "unterminated.proto"
                message M {}
                """;
        assertThat(ProtoImports.of(proto)).isEmpty();
    }

    @Test
    void recognizesSingleQuotedPaths() {
        String proto = """
                syntax = "proto3";
                import 'single.proto';
                """;
        assertThat(ProtoImports.of(proto)).containsExactly("single.proto");
    }

    @Test
    void findsEveryImportOnASingleLine() {
        String proto = "syntax = \"proto3\"; import \"first.proto\"; import \"second.proto\"; message M {}"
                + " import \"third.proto\";";
        assertThat(ProtoImports.of(proto)).containsExactly("first.proto", "second.proto", "third.proto");
    }

    @Test
    void needsNoWhitespaceBetweenTheKeywordAndThePath() {
        String proto = """
                syntax = "proto3";
                import"tight.proto";
                import public"tight-modified.proto";
                """;
        assertThat(ProtoImports.of(proto)).containsExactly("tight.proto", "tight-modified.proto");
    }

    @Test
    void rejectsAnEmptyPath() {
        assertThat(ProtoImports.of("import \"\";")).isEmpty();
    }

    @Test
    void anUnterminatedBlockCommentReadsAsPlainText() {
        // Without a closing marker the comment never forms, so text after the '/' still
        // scans: the import on the next line is at a line start and is found, while one
        // glued to the same line as the marker is not.
        assertThat(ProtoImports.of("/* unterminated\nimport \"after.proto\";\n"))
                .containsExactly("after.proto");
        assertThat(ProtoImports.of("/* import \"hidden.proto\";")).isEmpty();
    }

    @Test
    void aBlockCommentOnItsOwnLineDoesNotHideTheNextImport() {
        String proto = """
                /* header */
                import "real.proto";
                """;
        assertThat(ProtoImports.of(proto)).containsExactly("real.proto");
    }

    @Test
    void aModifierMayBeFollowedByALineBreak() {
        String proto = "import weak\n    \"broken-line.proto\";\n";
        assertThat(ProtoImports.of(proto)).containsExactly("broken-line.proto");
    }

    @Test
    void aKeywordGluedToTheModifierIsNotAnImport() {
        assertThat(ProtoImports.of("importpublic \"glued.proto\";")).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "import \"google/protobuf/timestamp.proto\";",
            "import 'google/protobuf/timestamp.proto';",
            "import\"google/protobuf/timestamp.proto\";",
            "import weak'google/protobuf/timestamp.proto';",
            "import public \"google/protobuf/timestamp.proto\";",
            "import \"google/\" 'protobuf/' /* split */ \"timestamp.proto\";",
            "import \"\\x67oogle/protobuf/time\\163tamp.proto\";",
            "import \"google/proto\\buf/timestamp.proto\";",
            "import \"google//protobuf/./timestamp.proto\";",
            "import \"google/protobuf\\\\timestamp.proto\";",
            "import // comment\n 'google/protobuf/timestamp.proto' /* c */ ;",
            "option java_package = \"/* \"; import 'google/protobuf/timestamp.proto'; option java_outer_classname = \"*/\";",
            "option java_package = '\\'\"'; import \"google/protobuf/timestamp.proto\";"})
    void readsAnImportAsTheCompilerDoes(String statement) {
        String proto = "syntax = \"proto3\"; " + statement + " message M {}";
        ProtoFileElement parsed = ProtoParser.Companion.parse(Location.get("m.proto"), proto);
        List<String> compiler = Stream.of(parsed.getImports(), parsed.getPublicImports(), parsed.getWeakImports())
                .flatMap(List::stream).toList();

        assertThat(compiler).hasSize(1);
        assertThat(ProtoImports.of(proto).stream().map(ProtoImports::lookupPath).toList()).isEqualTo(compiler);
    }

    /** The compiler ends a line comment at a line feed only, so a quote after a bare CR hides nothing. */
    @Test
    void aCarriageReturnAloneDoesNotEndALineComment() {
        for (String comment : List.of("// it\r's", "//\r/*", "// \rimport \"gone.proto\";")) {
            assertThat(ProtoImports.of("syntax = \"proto3\"; " + comment + "\nimport \"a.proto\";\n/* */ 'x'"))
                    .as(comment.replace('\r', '~')).containsExactly("a.proto");
        }
        assertThat(ProtoImports.of("// a comment to the end\r'")).isEmpty();
    }

    @Test
    void onlyAsciiDigitsMakeANumericEscape() {
        assertThat(ProtoImports.of("import \"\\x\uFF16\uFF11.proto\"; import \"\\\u0661.proto\";"))
                .containsExactly("x\uFF16\uFF11.proto", "\u0661.proto");
    }

    @Test
    void anImportInsideAnotherStringLiteralIsIgnored() {
        assertThat(ProtoImports.of("option java_package = '; import \"no.proto\";';\nimport \"yes.proto\";"))
                .containsExactly("yes.proto");
    }

    @Test
    void anUnclosedLiteralDoesNotHideEarlierOrLaterStatements() {
        assertThat(ProtoImports.of("import \"a.proto\";\noption x = \"open;\n")).containsExactly("a.proto");
    }

    @ParameterizedTest
    @ValueSource(strings = {"/* ", "import /* ", "import\n", "\"\\\"", "import \"a\" ", "import '\\' ", "import public "})
    void repeatedOpenersScanInLinearTime(String unit) {
        String proto = unit.repeat(4_000_000 / unit.length());
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> ProtoImports.of(proto));
    }
}
