package ai.protomolt.proto.registry;

import ai.protomolt.proto.registry.FederationPeer.FederatedReference;
import ai.protomolt.proto.registry.FederationSchemaIdentity.CompiledIdentity;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.Options;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SubjectMirrorOutcome;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SyncReport;
import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A write to the destination fails in the middle of a mirror, and the mirror runs again when the
 * destination is well. The failed run may leave out what it likes, but what it does write must be
 * what a run without a failure writes, in that order: a registry only appends, so a version in
 * the wrong place keeps out the ones that belong before it for good.
 */
class MirrorAfterFailedWriteTest {

    private static final String SYNTAX = "syntax = \"proto3\"; ";
    private static final String BASE_1 = SYNTAX + "package b; message Base { string id = 1; }";
    private static final String BASE_2 =
            SYNTAX + "package b; message Base { string id = 1; string more = 2; }";
    private static final String X_1 = SYNTAX
            + "package x; import \"base.proto\"; message X { b.Base base = 1; }";
    private static final String X_2 = SYNTAX
            + "package x; import \"base.proto\"; message X { b.Base base = 1; string more = 2; }";
    private static final String USES_X = SYNTAX
            + "package o; import \"x.proto\"; message Order { x.X x = 1; }";

    /** What becomes of a write that does not succeed. */
    private enum Failure {
        /** Nothing is written. */
        REFUSED,
        /** Another writer was faster, and nothing is written. */
        RACED,
        /** The version is written, and the answer does not arrive. */
        ANSWER_LOST
    }

    private final TextRegistry source = new TextRegistry("source");
    private final TextRegistry destination = new TextRegistry("destination");

    @ParameterizedTest
    @EnumSource(Failure.class)
    void aFileOfABinarySetIsNotWrittenAheadOfTheVersionsItsSubjectStillWaitsFor(Failure failure) {
        source.add("base.proto", BASE_1);
        source.add("base.proto", BASE_2);
        source.add("x.proto", X_1, "base.proto", "1");
        source.add("x.proto", X_2, "base.proto", "2");
        TextRegistry copies = new TextRegistry("copies");
        copies.add("base.proto", BASE_1);
        copies.add("x.proto", X_2 + " message Extra { string id = 1; }", "base.proto", "1");
        source.addBinary("orders", copies, USES_X, "x.proto");
        destination.fails("base.proto@2", failure);

        SyncReport failed = mirror(source, destination);

        assertThat(failed.hasConflicts()).isTrue();
        assertThat(destination.texts("x.proto")).containsExactly(X_1);

        assertRepaired();
        assertThat(destination.texts("x.proto")).startsWith(X_1, X_2).hasSize(3);
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void theFilesOfTwoBinarySetsKeepTheirOrderWhenTheFirstWaitsForAFailedWrite(Failure failure) {
        TextRegistry first = new TextRegistry("first");
        first.add("base.proto", BASE_1);
        first.add("x.proto", X_1, "base.proto", "1");
        source.addBinary("first", first, USES_X, "x.proto");
        TextRegistry second = new TextRegistry("second");
        second.add("moved.proto", BASE_1);
        second.add("x.proto", X_2.replace("base.proto", "moved.proto"), "moved.proto", "1");
        source.addBinary("second", second, USES_X.replace("package o", "package p"), "x.proto");
        destination.fails("base.proto@1", failure);

        assertThat(mirror(source, destination).hasConflicts()).isTrue();

        assertThat(destination.texts("x.proto")).isEmpty();
        assertThat(destination.texts("moved.proto")).hasSize(1);
        assertRepaired();
        assertThat(destination.texts("x.proto")).hasSize(2);
    }

    @ParameterizedTest
    @EnumSource(Failure.class)
    void nothingIsWrittenThatRefersToAFailedVersion(Failure failure) {
        source.add("base.proto", BASE_1);
        source.add("base.proto", BASE_2);
        source.add("x.proto", X_1, "base.proto", "2");
        source.add("orders", USES_X + " import \"late.proto\";", "x.proto", "1", "late.proto", "1");
        source.add("late.proto", SYNTAX + "package late;");
        destination.fails("base.proto@2", failure);

        SyncReport failed = mirror(source, destination);

        assertThat(destination.attempts)
                .containsExactly("base.proto@1", "base.proto@2", "late.proto@1");
        assertThat(failed.subjects()).satisfiesExactly(
                base -> assertThat(base.conflicts()).singleElement().asString().startsWith("v2: "),
                x -> assertThat(x.conflicts()).containsExactly(
                        "v1: references unresolved after synchronization: base.proto@2"),
                orders -> assertThat(orders.conflicts()).containsExactly(
                        "v1: references unresolved after synchronization: x.proto@1"),
                late -> assertThat(late.conflicts()).isEmpty());
        assertRepaired();
    }

    /**
     * user.proto waits for x.proto, and that one for base.proto, whose first version fails or is no
     * schema. Whoever is visited first, the copies in the sets take nobody's place.
     */
    @ParameterizedTest
    @CsvSource({"true, REFUSED", "false, REFUSED", "true,", "false,"})
    void aFileOfABinarySetWaitsHoweverFarAwayTheFailureIs(boolean reversed, Failure failure) {
        source.add("base.proto", failure == null ? "not a schema" : BASE_1);
        source.add("x.proto", X_1, "base.proto", "1");
        source.add("user.proto", USES_X, "x.proto", "1");
        source.reversed = reversed;
        TextRegistry copies = new TextRegistry("copies");
        copies.add("x.proto", SYNTAX + "package x; message X { string id = 1; }");
        copies.add("user.proto", SYNTAX + "package u; message User { string id = 1; }");
        source.addBinary("first", copies, USES_X, "x.proto");
        source.addBinary("second", copies,
                SYNTAX + "package s; import \"user.proto\"; message Set { u.User user = 1; }", "user.proto");
        destination.fails("base.proto@1", failure);

        SyncReport failed = mirror(source, destination);

        assertThat(failed.subjects()).allSatisfy(
                outcome -> assertThat(outcome.conflicts()).hasSize(1));
        assertThat(destination.subjects()).isEmpty();
    }

    @Test
    void aFileOfABinarySetThatIsWrittenAlreadyIsUsedAlthoughItsSubjectStopped() {
        source.add("base.proto", BASE_1);
        source.add("base.proto", BASE_2);
        TextRegistry copies = new TextRegistry("copies");
        copies.add("base.proto", BASE_1);
        source.addBinary("orders", copies, X_1, "base.proto");
        destination.fails("base.proto@2", Failure.REFUSED);

        assertThat(mirror(source, destination).subjects()).satisfiesExactly(
                base -> assertThat(base.conflicts()).hasSize(1),
                orders -> assertThat(orders.conflicts()).isEmpty());

        assertThat(destination.history("orders")).singleElement().satisfies(orders ->
                assertThat(orders.references()).containsExactly(
                        new FederatedReference("base.proto", "base.proto", "1")));
    }

    /** A subject that nobody refers to is in conflict for good. The others are written as without it. */
    @Test
    void aSubjectThatStopsDoesNotChangeTheOrderOfTheOthers() {
        String subject = "alone";
        for (int seed = 0; seed < 20; seed++) {
            TextRegistry alone = randomSource(new Random(seed));
            TextRegistry clean = new TextRegistry("clean");
            boolean conflicts = mirror(alone, clean).hasConflicts();
            alone.add(subject, SYNTAX + "message Mine { string id = 1; }");
            TextRegistry other = new TextRegistry("other");
            other.add(subject, SYNTAX + "message Theirs { string id = 1; }");

            SyncReport report = mirror(alone, other);

            assertThat(report.subjects()).filteredOn(outcome -> !outcome.conflicts().isEmpty())
                    .extracting(SubjectMirrorOutcome::sourceSubject).contains(subject)
                    .satisfies(stopped -> assertThat(stopped.size() > 1).isEqualTo(conflicts));
            Map<String, List<String>> texts = other.texts();
            texts.remove(subject);
            assertThat(texts).as("seed %d", seed).isEqualTo(clean.texts());
        }
    }

    /**
     * With any failures: every subject gets the first versions of a clean run, or all of them. The
     * next run repairs these sources. It cannot repair every one: which of two copies of a file is
     * written first depends on what the destination holds of the files they import.
     */
    @Test
    void aRunWithFailuresKeepsTheOrderAndTheNextOneRepairsIt() {
        Tally tally = new Tally();
        for (int seed = 0; seed < 40; seed++) {
            tally.add(seed);
        }
        assertThat(tally.outOfOrder).isEmpty();
        assertThat(tally.notRepaired).isEmpty();
        assertThat(tally.failedRuns).isGreaterThan(30);
    }

    /** A second run without a failure gives what a single one does, and a third has nothing to do. */
    private void assertRepaired() {
        TextRegistry clean = new TextRegistry("clean");
        assertThat(mirror(source, clean).hasConflicts()).isFalse();
        destination.failure = version -> null;

        SyncReport repair = mirror(source, destination);

        assertThat(repair.subjects())
                .allSatisfy(outcome -> assertThat(outcome.conflicts()).isEmpty());
        for (String subject : clean.subjects()) {
            assertThat(destination.texts(subject)).isEqualTo(clean.texts(subject));
        }
        assertThat(mirror(source, destination).totalVersionsMirrored()).isZero();
        assertThat(destination.unknownReferences).isEmpty();
    }

    private static SyncReport mirror(TextRegistry from, TextRegistry to) {
        return SelectiveRegistryFederation.mirror(from, to, Options.matching(subject -> true));
    }

    /** What a number of random mirrors came to. */
    private static final class Tally {
        final List<String> outOfOrder = new ArrayList<>();
        final List<String> notRepaired = new ArrayList<>();
        int failedRuns;

        void add(int seed) {
            TextRegistry source = randomSource(new Random(seed));
            TextRegistry clean = new TextRegistry("clean");
            if (mirror(source, clean).hasConflicts()) {
                return;
            }
            Random random = new Random(seed);
            for (int run = 0; run < 3; run++) {
                TextRegistry destination = new TextRegistry("destination");
                double rate = 0.05 + random.nextDouble() * 0.3;
                destination.failure = version -> random.nextDouble() < rate
                        ? Failure.values()[random.nextInt(Failure.values().length)] : null;
                if (!mirror(source, destination).hasConflicts()) {
                    continue;
                }
                failedRuns++;
                destination.texts().forEach((subject, texts) -> {
                    if (Collections.indexOfSubList(clean.texts(subject), texts) != 0) {
                        outOfOrder.add("seed " + seed + ": " + subject + " has " + texts);
                    }
                });
                destination.failure = version -> null;
                SyncReport repair = mirror(source, destination);
                if (repair.hasConflicts() || !destination.unknownReferences.isEmpty()
                        || !destination.texts().equals(clean.texts())) {
                    notRepaired.add("seed " + seed + ", run " + run + ": " + repair.subjects());
                }
            }
        }
    }

    /**
     * A few files that import one another, most of them subjects with a history, and binary sets
     * that hold copies of them: older ones, ones with other imports, and ones with a message more.
     */
    private static TextRegistry randomSource(Random random) {
        TextRegistry source = new TextRegistry("source");
        int files = 2 + random.nextInt(3);
        for (int file = 0; file < files; file++) {
            int[] imported = new int[file];
            int versions = random.nextInt(4);
            for (int fields = 0; fields < versions; fields++) {
                for (int i = 0; i < file; i++) {
                    int newest = source.texts("f" + i + ".proto").size();
                    if (newest > 0 && (imported[i] > 0 || random.nextBoolean())) {
                        imported[i] = Math.max(1, imported[i])
                                + random.nextInt(newest - Math.max(1, imported[i]) + 1);
                    }
                }
                addFile(source, file, fields, imported, "");
            }
        }
        int sets = 1 + random.nextInt(3);
        for (int set = 0; set < sets; set++) {
            TextRegistry copies = new TextRegistry("copies");
            for (int file = 0; file < files; file++) {
                int[] imported = new int[file];
                for (int i = 0; i < file; i++) {
                    imported[i] = random.nextInt(2);
                }
                addFile(copies, file, random.nextInt(3), imported,
                        random.nextInt(3) == 0 ? " message Extra { string id = 1; }" : "");
            }
            String used = "f" + random.nextInt(files);
            source.addBinary("set" + set, copies, SYNTAX + "package set" + set + "; import \""
                    + used + ".proto\"; message Set { " + used + ".File file = 1; }", used + ".proto");
        }
        return source;
    }

    /** Adds file number {@code file}, which uses the given version, if any, of each one before it. */
    private static void addFile(
            TextRegistry registry, int file, int fields, int[] imported, String more) {
        StringBuilder imports = new StringBuilder();
        StringBuilder message = new StringBuilder("message File { string id = 1;");
        List<String> references = new ArrayList<>();
        for (int i = 0; i < imported.length; i++) {
            if (imported[i] > 0) {
                imports.append("import \"f").append(i).append(".proto\"; ");
                message.append(" f").append(i).append(".File f").append(i)
                        .append(" = ").append(10 + i).append(';');
                references.addAll(List.of("f" + i + ".proto", Integer.toString(imported[i])));
            }
        }
        for (int field = 0; field < fields; field++) {
            message.append(" string s").append(field).append(" = ").append(20 + field).append(';');
        }
        registry.add("f" + file + ".proto",
                SYNTAX + "package f" + file + "; " + imports + message + " }" + more,
                references.toArray(String[]::new));
    }

    /** A registry in memory that takes text only and can fail a write. */
    private static final class TextRegistry implements FederationPeer {

        private final String target;
        private final Map<String, List<FederatedVersion>> histories = new LinkedHashMap<>();
        /** Every write that was asked for, as {@code subject@version}. */
        private final List<String> attempts = new ArrayList<>();
        private final List<FederatedReference> unknownReferences = new ArrayList<>();
        private boolean reversed;
        /** What becomes of the write of {@code subject@version}; null when it succeeds. */
        private Function<String, Failure> failure = version -> null;

        private TextRegistry(String target) {
            this.target = target;
        }

        private void fails(String version, Failure how) {
            failure = asked -> asked.equals(version) ? how : null;
        }

        /** Adds a version that refers to the given pairs of a file, also a subject, and a version. */
        private void add(String subject, String text, String... references) {
            append(subject, text, references(references), null);
        }

        /** Adds a set of one file, whose text is given, and all that it imports from the copies. */
        private void addBinary(String subject, TextRegistry copies, String text, String imported) {
            FederatedVersion root = new FederatedVersion(
                    subject, "1", text, references(imported, "1"), null);
            CompiledIdentity compiled = FederationSchemaIdentity.compile(root, copies::find);
            ByteString bytes = compiled.closureSet().toByteString();
            String digest = DescriptorSetArtifacts.sha256(bytes);
            append(subject, "", List.of(), new DescriptorRegistrationResult.Artifact(
                    compiled.rootPath(), digest, digest, bytes));
        }

        private static List<FederatedReference> references(String... pairs) {
            List<FederatedReference> references = new ArrayList<>();
            for (int i = 0; i < pairs.length; i += 2) {
                references.add(new FederatedReference(pairs[i], pairs[i], pairs[i + 1]));
            }
            return references;
        }

        private String append(
                String subject,
                String text,
                List<FederatedReference> references,
                DescriptorRegistrationResult.Artifact artifact) {
            List<FederatedVersion> history =
                    histories.computeIfAbsent(subject, key -> new ArrayList<>());
            String label = Integer.toString(history.size() + 1);
            history.add(new FederatedVersion(subject, label, text, references, artifact));
            return label;
        }

        private Optional<FederatedVersion> find(String subject, String label) {
            return history(subject).stream()
                    .filter(version -> version.versionLabel().equals(label)).findFirst();
        }

        private List<String> texts(String subject) {
            return history(subject).stream().map(FederatedVersion::schemaText).toList();
        }

        private Map<String, List<String>> texts() {
            Map<String, List<String>> texts = new HashMap<>();
            histories.keySet().forEach(subject -> texts.put(subject, texts(subject)));
            return texts;
        }

        @Override
        public String target() {
            return target;
        }

        @Override
        public List<String> subjects() {
            List<String> subjects = List.copyOf(histories.keySet());
            return reversed ? subjects.reversed() : subjects;
        }

        @Override
        public List<FederatedVersion> history(String subject) {
            return List.copyOf(histories.getOrDefault(subject, List.of()));
        }

        @Override
        public RegisteredVersion registerTextVersion(
                String subject, String text, List<FederatedReference> references) {
            references.stream()
                    .filter(reference -> find(reference.subject(), reference.versionLabel()).isEmpty())
                    .forEach(unknownReferences::add);
            for (FederatedVersion version : history(subject)) {
                if (version.schemaText().equals(text) && version.references().equals(references)) {
                    return new RegisteredVersion(version.versionLabel(), false);
                }
            }
            String version = subject + "@" + (history(subject).size() + 1);
            attempts.add(version);
            Failure how = failure.apply(version);
            if (how == Failure.REFUSED) {
                throw new RegistryStoreException("503 for " + version);
            }
            if (how == Failure.RACED) {
                throw new ConcurrentRegistrationConflictException(
                        "409 for " + version, new IllegalStateException("head moved"));
            }
            String label = append(subject, text, references, null);
            if (how == Failure.ANSWER_LOST) {
                throw new RegistryStoreException("no answer for " + version);
            }
            return new RegisteredVersion(label, true);
        }
    }
}
