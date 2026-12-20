package ai.protomolt.proto.kafka.serde;

import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that test configurations keep stock Apache {@code kafka-clients} while still resolving
 * Confluent's reference protobuf serializer and schema registry client for interop suites.
 */
class SerdeClasspathResolutionTest {

    private static final String KAFKA_VERSION_RESOURCE = "kafka/kafka-version.properties";
    private static final String CONFLUENT_FORK_SUFFIX = "-ccs";
    private static final String KAFKA_CLIENTS_PREFIX = "kafka-clients-";
    private static final String PROTOBUF_SERIALIZER_PREFIX = "kafka-protobuf-serializer-";
    private static final String REGISTRY_CLIENT_PREFIX = "kafka-schema-registry-client-";

    @Test
    void resolvesStockKafkaClientsAlongsideConfluentInteropArtifacts() throws Exception {
        String kafkaVersion = readKafkaClientsVersion();
        assertThat(kafkaVersion)
                .as("stock Apache kafka-clients version")
                .isNotBlank()
                .doesNotContain(CONFLUENT_FORK_SUFFIX);

        Path kafkaClientsJar = codeSourcePath(KafkaProducer.class);
        assertThat(kafkaClientsJar.getFileName().toString())
                .isEqualTo(KAFKA_CLIENTS_PREFIX + kafkaVersion + ".jar");

        List<String> jarNames = runtimeClasspathJarNames();
        assertThat(jarNames)
                .filteredOn(name -> name.startsWith(KAFKA_CLIENTS_PREFIX))
                .containsExactly(KAFKA_CLIENTS_PREFIX + kafkaVersion + ".jar")
                .noneMatch(name -> name.contains(CONFLUENT_FORK_SUFFIX));

        Path serializerJar = codeSourcePath(KafkaProtobufSerializer.class);
        Path registryClientJar = codeSourcePath(CachedSchemaRegistryClient.class);
        assertThat(serializerJar.getFileName().toString())
                .startsWith(PROTOBUF_SERIALIZER_PREFIX)
                .endsWith(".jar");
        assertThat(registryClientJar.getFileName().toString())
                .startsWith(REGISTRY_CLIENT_PREFIX)
                .endsWith(".jar");

        try (var protoMoltSerializer = new ProtoMoltProtobufSerializer();
             var referenceSerializer = new KafkaProtobufSerializer<>()) {
            assertThat(protoMoltSerializer).isNotNull();
            assertThat(referenceSerializer).isNotNull();
        }
    }

    private static String readKafkaClientsVersion() throws IOException {
        Properties properties = new Properties();
        try (InputStream in = KafkaProducer.class.getClassLoader()
                .getResourceAsStream(KAFKA_VERSION_RESOURCE)) {
            assertThat(in)
                    .as("classpath resource %s", KAFKA_VERSION_RESOURCE)
                    .isNotNull();
            properties.load(in);
        }
        return properties.getProperty("version", "").trim();
    }

    private static Path codeSourcePath(Class<?> type) throws URISyntaxException {
        return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
    }

    private static List<String> runtimeClasspathJarNames() {
        String rawClasspath = System.getProperty("java.class.path", "");
        String separator = File.pathSeparator;
        List<String> names = new ArrayList<>();
        int start = 0;
        while (start <= rawClasspath.length()) {
            int next = rawClasspath.indexOf(separator, start);
            String entry = next < 0
                    ? rawClasspath.substring(start)
                    : rawClasspath.substring(start, next);
            if (!entry.isEmpty()) {
                Path fileName = Path.of(entry.trim()).getFileName();
                if (fileName != null) {
                    names.add(fileName.toString());
                }
            }
            if (next < 0) {
                break;
            }
            start = next + separator.length();
        }
        return names;
    }
}
