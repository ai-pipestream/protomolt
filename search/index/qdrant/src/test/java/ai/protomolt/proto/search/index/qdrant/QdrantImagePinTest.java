package ai.protomolt.proto.search.index.qdrant;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** The Qdrant the live suites boot is the one the version catalog pins. */
class QdrantImagePinTest {

    private static final String KEY = "qdrant-image = \"";

    @Test
    void fixtureBootsTheCatalogImage() throws IOException {
        assertEquals("qdrant/qdrant:" + catalogTag(), QdrantContainer.image());
    }

    private static String catalogTag() throws IOException {
        Path directory = Path.of("").toAbsolutePath();
        while (!Files.exists(directory.resolve("gradle/libs.versions.toml"))) {
            directory = directory.getParent();
            if (directory == null) {
                throw new IllegalStateException("gradle/libs.versions.toml not found above the working directory");
            }
        }
        List<String> pins = Files.readAllLines(directory.resolve("gradle/libs.versions.toml")).stream()
                .filter(line -> line.startsWith(KEY))
                .toList();
        assertEquals(1, pins.size(), "the catalog must pin qdrant-image once");
        String pin = pins.getFirst();
        return pin.substring(KEY.length(), pin.indexOf('"', KEY.length()));
    }
}
