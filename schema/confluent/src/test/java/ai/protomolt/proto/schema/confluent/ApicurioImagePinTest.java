package ai.protomolt.proto.schema.confluent;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** The registry the Apicurio suites boot is the one the version catalog pins. */
class ApicurioImagePinTest {

    private static final String KEY = "apicurio-image = \"";

    @Test
    void fixtureBootsTheCatalogImage() throws IOException {
        assertEquals("apicurio/apicurio-registry:" + catalogTag(), ApicurioRegistryContainer.image());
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
        assertEquals(1, pins.size(), "the catalog must pin apicurio-image once");
        String pin = pins.getFirst();
        return pin.substring(KEY.length(), pin.indexOf('"', KEY.length()));
    }
}
