package ai.protomolt.proto.registry;

import ai.protomolt.proto.registry.FederationPeer.FederatedVersion;
import ai.protomolt.proto.registry.FederationSchemaIdentity.DecomposedBinary;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.Options;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SyncReport;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto.EnumReservedRange;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.DescriptorProtos.MethodOptions.IdempotencyLevel;
import com.google.protobuf.TextFormat;
import com.google.protobuf.TextFormat.ParseException;
import com.google.protobuf.UnknownFieldSet;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Only a file below the entry file changes, in every way a file can change. The new version
 * must reach a registry that takes text only, together with every file on the way to it, whether
 * the versions are mirrored one by one or in one run, and whether that registry gives back the
 * text it was given or its own form of it.
 */
class ImportedFileChangeMirrorTest {

    private static final String PROTO2 = "syntax: 'proto2'";
    private static final String PROTO3 = "syntax: 'proto3'";

    /** One way to change the leaf file. */
    private record Change(String name, String syntax, Consumer<FileDescriptorProto.Builder> edit) {
        @Override
        public String toString() {
            return name;
        }
    }

    /** What a registry makes of a text it stores. */
    private enum Storage {
        AS_GIVEN {
            @Override
            String of(String text) {
                return text;
            }
        },
        REWRITTEN {
            @Override
            String of(String text) {
                return "// Kept by the registry.\n" + text.replace("\n", "\n\n");
            }
        };

        abstract String of(String text);
    }

    private static final List<Change> CHANGES = List.of(
            new Change("a new field", PROTO3, leaf -> message(leaf).addFieldBuilder()
                    .setName("c").setNumber(3).setType(Type.TYPE_BOOL).setLabel(Label.LABEL_OPTIONAL)),
            new Change("a field type", PROTO3, leaf -> message(leaf).getFieldBuilder(1)
                    .setType(Type.TYPE_INT64)),
            new Change("a field label", PROTO3, leaf -> message(leaf).getFieldBuilder(1)
                    .setLabel(Label.LABEL_REPEATED)),
            new Change("a field option", PROTO3, leaf -> message(leaf).getFieldBuilder(1)
                    .getOptionsBuilder().setDeprecated(true)),
            new Change("a custom field option", PROTO2, leaf -> message(leaf).getFieldBuilder(1)
                    .setOptions(FieldOptions.newBuilder().setUnknownFields(UnknownFieldSet.newBuilder()
                            .addField(50001, UnknownFieldSet.Field.newBuilder().addVarint(9).build())
                            .build()))),
            new Change("the bytes of a custom option", PROTO2, leaf -> leaf.getMessageTypeBuilder(1)
                    .setOptions(mark(0xC3, 0x88))),
            new Change("a default value", PROTO2, leaf -> message(leaf).getFieldBuilder(1)
                    .setDefaultValue("7")),
            new Change("a default value with an escape", PROTO2, leaf -> message(leaf).getFieldBuilder(0)
                    .setDefaultValue("C:\\ \"\n")),
            new Change("a JSON name in proto2", PROTO2, leaf -> message(leaf).getFieldBuilder(1)
                    .setJsonName("other")),
            new Change("a JSON name in proto3", PROTO3, leaf -> message(leaf).getFieldBuilder(1)
                    .setJsonName("other")),
            new Change("a message option", PROTO3, leaf -> message(leaf)
                    .getOptionsBuilder().setDeprecated(true)),
            new Change("reserved numbers", PROTO3, leaf -> message(leaf)
                    .addReservedRange(reserved(20, 31)).addReservedRange(reserved(40, 41))),
            new Change("reserved numbers up to the last", PROTO2, leaf -> message(leaf)
                    .addReservedRange(reserved(500, 536870912))),
            new Change("reserved names", PROTO2, leaf -> message(leaf)
                    .addReservedName("old").addReservedName("older")),
            new Change("an extension range", PROTO2, leaf -> message(leaf)
                    .addExtensionRangeBuilder().setStart(300).setEnd(401)),
            new Change("an extension", PROTO2, leaf -> leaf.addExtensionBuilder()
                    .setName("more").setNumber(120).setExtendee(".leaf.Leaf")
                    .setType(Type.TYPE_STRING).setLabel(Label.LABEL_OPTIONAL)),
            new Change("a file option", PROTO3, leaf -> leaf
                    .getOptionsBuilder().setJavaPackage("org.example")),
            new Change("an enum value", PROTO3, leaf -> leaf.getEnumTypeBuilder(0)
                    .addValueBuilder().setName("RED").setNumber(1)),
            new Change("an enum option", PROTO3, leaf -> leaf.getEnumTypeBuilder(0)
                    .getOptionsBuilder().setDeprecated(true)),
            new Change("an enum value option", PROTO3, leaf -> leaf.getEnumTypeBuilder(0)
                    .getValueBuilder(0).getOptionsBuilder().setDeprecated(true)),
            new Change("reserved enum numbers", PROTO3, leaf -> leaf.getEnumTypeBuilder(0)
                    .addReservedRange(EnumReservedRange.newBuilder().setStart(-9).setEnd(-3))
                    .addReservedRange(EnumReservedRange.newBuilder().setStart(50).setEnd(Integer.MAX_VALUE))),
            new Change("the end of a reserved enum range", PROTO3, leaf -> leaf.getEnumTypeBuilder(1)
                    .getReservedRangeBuilder(0).setEnd(Integer.MAX_VALUE)),
            new Change("a reserved enum name", PROTO3, leaf -> leaf.getEnumTypeBuilder(0)
                    .addReservedName("BLUE")),
            new Change("a method", PROTO3, leaf -> leaf.getServiceBuilder(0).addMethodBuilder()
                    .setName("Drop").setInputType(".leaf.Leaf").setOutputType(".leaf.Leaf")),
            new Change("a streaming method", PROTO3, leaf -> leaf.getServiceBuilder(0)
                    .getMethodBuilder(0).setServerStreaming(true)),
            new Change("a method option", PROTO3, leaf -> leaf.getServiceBuilder(0)
                    .getMethodBuilder(0).getOptionsBuilder()
                    .setIdempotencyLevel(IdempotencyLevel.IDEMPOTENT)),
            new Change("a service option", PROTO3, leaf -> leaf.getServiceBuilder(0)
                    .getOptionsBuilder().setDeprecated(true)));

    static Stream<Arguments> everyChange() {
        return Stream.of(Storage.values()).flatMap(storage ->
                Stream.of(false, true).flatMap(throughAnotherFile ->
                        CHANGES.stream().map(change -> arguments(change, throughAnotherFile, storage))));
    }

    @ParameterizedTest(name = "{0}, through another file: {1}, stored {2}")
    @MethodSource("everyChange")
    void reachesTheDestinationOneVersionAtATime(
            Change change, boolean throughAnotherFile, Storage storage) {
        try (Registries registries = new Registries(storage)) {
            FileDescriptorProto.Builder leaf = leaf(change.syntax());
            registries.register("e", leaf, throughAnotherFile);
            registries.mirrorCompletely(false);

            change.edit().accept(leaf);
            registries.register("e", leaf, throughAnotherFile);
            registries.mirrorCompletely(false);

            registries.register("e", withAnotherField(leaf), throughAnotherFile);
            registries.mirrorCompletely(false);
        }
    }

    @ParameterizedTest(name = "{0}, through another file: {1}, stored {2}")
    @MethodSource("everyChange")
    void reachesTheDestinationWithTheVersionBefore(
            Change change, boolean throughAnotherFile, Storage storage) {
        try (Registries registries = new Registries(storage)) {
            FileDescriptorProto.Builder leaf = leaf(change.syntax());
            registries.register("e", leaf, throughAnotherFile);
            change.edit().accept(leaf);
            registries.register("e", leaf, throughAnotherFile);
            registries.mirrorCompletely(false);

            registries.register("e", withAnotherField(leaf), throughAnotherFile);
            registries.mirrorCompletely(false);
        }
    }

    /** Any mixture of the changes, two subjects on one leaf file, mirrored at any moment. */
    @ParameterizedTest
    @EnumSource(Storage.class)
    void everyVersionOfARandomHistoryReachesTheDestination(Storage storage) {
        for (int seed = 0; seed < 60; seed++) {
            Random random = new Random(seed);
            String syntax = random.nextBoolean() ? PROTO2 : PROTO3;
            List<Change> changes = CHANGES.stream()
                    .filter(change -> change.syntax().equals(syntax)).toList();
            boolean throughAnotherFile = random.nextInt(4) > 0;
            int subjects = 1 + random.nextInt(2);
            Map<Integer, FileDescriptorProto.Builder> leaves = new HashMap<>();
            try (Registries registries = new Registries(storage)) {
                int versions = 3 + random.nextInt(5);
                for (int version = 0; version < versions; version++) {
                    int subject = random.nextInt(subjects);
                    // A subject starts from the first leaf or from what the other one made of it.
                    FileDescriptorProto.Builder leaf = leaves.computeIfAbsent(subject, key ->
                            leaves.isEmpty() || random.nextBoolean()
                                    ? leaf(syntax) : leaves.get(1 - key).clone());
                    if (random.nextInt(4) > 0) {
                        FileDescriptorProto.Builder changed = leaf.clone();
                        changes.get(random.nextInt(changes.size())).edit().accept(changed);
                        if (isValid(changed)) {
                            leaf = changed;
                            leaves.put(subject, changed);
                        }
                    }
                    registries.register("e" + subject, leaf, throughAnotherFile);
                    if (random.nextInt(3) == 0) {
                        registries.mirrorCompletely(random.nextBoolean());
                    }
                }
                registries.mirrorCompletely(random.nextBoolean());
            } catch (AssertionError e) {
                throw new AssertionError("history with seed " + seed + ": " + e.getMessage(), e);
            }
        }
    }

    /** Whether the edit could be made once more: two fields named alike are no history. */
    private static boolean isValid(FileDescriptorProto.Builder leaf) {
        try {
            BinaryDescriptorValidator.validate("leaf", set(leaf), "leaf.proto");
            return true;
        } catch (InvalidSchemaException e) {
            return false;
        }
    }

    /** A source of descriptor sets and a text registry that is mirrored to from it. */
    private static final class Registries implements AutoCloseable {
        final InMemorySchemaRegistryStore source = new InMemorySchemaRegistryStore();
        final InMemorySchemaRegistryStore destination = new InMemorySchemaRegistryStore();
        final Storage storage;

        Registries(Storage storage) {
            this.storage = storage;
            source.setGlobalCompatibilityMode("NONE");
            destination.setGlobalCompatibilityMode("NONE");
        }

        void register(String subject, FileDescriptorProto.Builder leaf, boolean throughAnotherFile) {
            ByteString set = throughAnotherFile
                    ? set(leaf, holder("middle", "leaf.proto", ".leaf.Leaf"),
                            holder(subject, "middle.proto", ".middle.Holder"))
                    : set(leaf, holder(subject, "leaf.proto", ".leaf.Leaf"));
            source.registerDescriptorSet(
                    new DescriptorRegistrationRequest(subject, set, subject + ".proto", ""));
        }

        /** Mirrors, compares every file of every version, and mirrors once more in vain. */
        void mirrorCompletely(boolean reversed) {
            SyncReport report = mirror(reversed);
            assertThat(report.errors()).isEmpty();
            assertThat(report.subjects())
                    .allSatisfy(outcome -> assertThat(outcome.conflicts()).isEmpty());
            for (String subject : source.subjects()) {
                assertThat(stored(subject)).containsExactlyElementsOf(expected(subject));
            }

            SyncReport again = mirror(!reversed);
            assertThat(again.hasConflicts()).isFalse();
            assertThat(again.totalVersionsMirrored()).isZero();
        }

        private SyncReport mirror(boolean reversed) {
            return SelectiveRegistryFederation.mirror(
                    new TextRegistry(source, Storage.AS_GIVEN, reversed),
                    new TextRegistry(destination, storage, false),
                    Options.matching(subject -> true));
        }

        /** The texts of each source version and all it imports, equal versions once. */
        private List<Map<String, String>> expected(String subject) {
            List<Map<String, String>> versions = new ArrayList<>();
            for (FederatedVersion version : StoreFederationPeer.of(source).history(subject)) {
                DecomposedBinary split = FederationSchemaIdentity.decomposeForTextTarget(version);
                Map<String, String> files = new TreeMap<>();
                files.put(subject, storage.of(split.rootVersion().schemaText()));
                for (FederatedVersion file : split.dependencyVersions()) {
                    files.put(file.subject(), storage.of(file.schemaText()));
                }
                if (!versions.contains(files)) {
                    versions.add(files);
                }
            }
            return versions;
        }

        private List<Map<String, String>> stored(String subject) {
            List<Map<String, String>> versions = new ArrayList<>();
            for (int version : destination.versions(subject)) {
                Map<String, String> files = new TreeMap<>();
                collect(subject, version, files);
                versions.add(files);
            }
            return versions;
        }

        private void collect(String subject, int version, Map<String, String> files) {
            var stored = destination.version(subject, version).orElseThrow();
            files.put(subject, stored.schemaText());
            for (SchemaReference reference : stored.references()) {
                collect(reference.subject(), reference.version(), files);
            }
        }

        @Override
        public void close() {
            source.close();
            destination.close();
        }
    }

    /** A store reached as a registry that takes text only and lists its subjects in either order. */
    private record TextRegistry(StoreFederationPeer store, Storage storage, boolean reversed)
            implements FederationPeer {

        TextRegistry(InMemorySchemaRegistryStore store, Storage storage, boolean reversed) {
            this(StoreFederationPeer.of(store), storage, reversed);
        }

        @Override
        public String target() {
            return "text registry";
        }

        @Override
        public List<String> subjects() {
            return reversed ? store.subjects().reversed() : store.subjects();
        }

        @Override
        public List<FederatedVersion> history(String subject) {
            return store.history(subject);
        }

        @Override
        public Optional<String> compatibilityMode(String subject) {
            return store.compatibilityMode(subject);
        }

        @Override
        public RegisteredVersion registerTextVersion(
                String subject, String schemaText, List<FederatedReference> references) {
            return store.registerTextVersion(subject, storage.of(schemaText), references);
        }
    }

    private static FileDescriptorProto.Builder leaf(String syntax) {
        String ranges = syntax.equals(PROTO2) ? "extension_range { start: 100 end: 200 }" : "";
        FileDescriptorProto.Builder leaf = file("""
                name: 'leaf.proto' package: 'leaf' dependency: 'google/protobuf/descriptor.proto'
                message_type {
                  name: 'Leaf'
                  field { name: 'a' number: 1 type: TYPE_STRING label: LABEL_OPTIONAL }
                  field { name: 'b' number: 2 type: TYPE_INT32 label: LABEL_OPTIONAL }
                """ + ranges + """
                }
                message_type { name: 'Marked' }
                enum_type { name: 'Color' value { name: 'NONE' number: 0 } }
                enum_type {
                  name: 'Shade' value { name: 'DARK' number: 0 }
                  reserved_range { start: 60 end: 536870911 }
                }
                service {
                  name: 'Finder'
                  method { name: 'Find' input_type: '.leaf.Leaf' output_type: '.leaf.Leaf' }
                }
                extension {
                  name: 'level' number: 50001 extendee: '.google.protobuf.FieldOptions'
                  type: TYPE_INT32 label: LABEL_OPTIONAL
                }
                extension {
                  name: 'mark' number: 50001 extendee: '.google.protobuf.MessageOptions'
                  type: TYPE_BYTES label: LABEL_OPTIONAL
                }
                """ + syntax);
        leaf.getMessageTypeBuilder(1).setOptions(mark(0xC8));
        return leaf;
    }

    /** The bytes {@code C8}, read as a character, are {@code C3 88} in UTF-8. */
    private static MessageOptions mark(int... bytes) {
        ByteString.Output value = ByteString.newOutput();
        for (int each : bytes) {
            value.write(each);
        }
        return MessageOptions.newBuilder().setUnknownFields(UnknownFieldSet.newBuilder()
                .addField(50001, UnknownFieldSet.Field.newBuilder()
                        .addLengthDelimited(value.toByteString()).build())
                .build()).build();
    }

    private static FileDescriptorProto.Builder withAnotherField(FileDescriptorProto.Builder leaf) {
        FileDescriptorProto.Builder changed = leaf.clone();
        message(changed).addFieldBuilder().setName("later").setNumber(9)
                .setType(Type.TYPE_STRING).setLabel(Label.LABEL_OPTIONAL);
        return changed;
    }

    /** A file named after its package with one message that has a field of an imported type. */
    private static FileDescriptorProto.Builder holder(
            String name, String importedFile, String importedType) {
        return file("""
                name: '%1$s.proto' package: '%1$s' syntax: 'proto3' dependency: '%2$s'
                message_type {
                  name: 'Holder'
                  field { name: 'held' number: 1 type: TYPE_MESSAGE type_name: '%3$s' label: LABEL_OPTIONAL }
                }
                """.formatted(name, importedFile, importedType));
    }

    private static FileDescriptorProto.Builder file(String text) {
        try {
            return TextFormat.parse(text, FileDescriptorProto.class).toBuilder();
        } catch (ParseException e) {
            throw new IllegalArgumentException(text, e);
        }
    }

    private static DescriptorProto.Builder message(FileDescriptorProto.Builder leaf) {
        return leaf.getMessageTypeBuilder(0);
    }

    private static DescriptorProto.ReservedRange reserved(int start, int end) {
        return DescriptorProto.ReservedRange.newBuilder().setStart(start).setEnd(end).build();
    }

    private static ByteString set(FileDescriptorProto.Builder... files) {
        FileDescriptorSet.Builder set = FileDescriptorSet.newBuilder();
        for (FileDescriptorProto.Builder file : files) {
            set.addFile(file);
        }
        return set.build().toByteString();
    }
}
