package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.OperationConflictException;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import org.eclipse.jgit.api.Git;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Operation records are files, so every allowed operation id must give a name a clone can hold. */
class OperationRecordPathTest {

    @TempDir
    Path tempDir;

    @ParameterizedTest
    @ValueSource(strings = {"a", "\u0436", "/"})
    void aRepositoryWithTheLongestOperationIdCanBeCloned(String letter) throws Exception {
        String longest = letter.repeat(DescriptorRegistrationRequest.MAX_OPERATION_ID_LENGTH);
        Path repository = tempDir.resolve("registry");
        try (GitSchemaRegistryStore store = GitSchemaRegistryStore.builder()
                .repositoryDir(repository).build()) {
            store.registerDescriptorSet(
                    DescriptorRegistrationRequest.withOperationId("note", set("first"), longest));

            Path clone = tempDir.resolve("clone");
            Git.cloneRepository().setURI(repository.toUri().toString())
                    .setDirectory(clone.toFile()).call().close();
            assertThat(clone.resolve("subjects/note/v1.proto")).exists();
            try (var records = Files.walk(clone.resolve("operations"))) {
                assertThat(records.filter(Files::isRegularFile)).singleElement().satisfies(
                        file -> assertThat(Files.readString(file)).contains("\"note\""));
            }

            // The record is found again under the same id, for a replay as well as for a conflict.
            assertThat(store.registerDescriptorSet(DescriptorRegistrationRequest
                    .withOperationId("note", set("first"), longest)).replayed()).isTrue();
            assertThatThrownBy(() -> store.registerDescriptorSet(DescriptorRegistrationRequest
                    .withOperationId("note", set("second"), longest)))
                    .isInstanceOf(OperationConflictException.class);
        }
    }

    @Test
    void differentIdsNeverShareARecord() {
        RegistryLayout layout = new RegistryLayout(tempDir);
        String longId = "a".repeat(256);
        String hashed = layout.operationRelPath(longId);

        assertThat(hashed).startsWith("operations/sha256/").endsWith(".json");
        assertThat(layout.operationRelPath("a".repeat(255) + "b")).isNotEqualTo(hashed);
        assertThat(layout.operationRelPath(hashed.substring(
                "operations/".length(), hashed.length() - ".json".length()))).isNotEqualTo(hashed);
        assertThat(layout.operationRelPath("fed:note:v1")).isEqualTo("operations/fed%3Anote%3Av1.json");
    }

    private static ByteString set(String messagePackage) {
        return FileDescriptorSet.newBuilder()
                .addFile(FileDescriptorProto.newBuilder()
                        .setName("note.proto").setPackage(messagePackage).setSyntax("proto3"))
                .build()
                .toByteString();
    }
}
