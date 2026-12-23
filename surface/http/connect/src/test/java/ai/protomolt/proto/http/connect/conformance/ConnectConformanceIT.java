package ai.protomolt.proto.http.connect.conformance;

import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The Connect conformance suite against the gateway: the pinned {@code connectconformance}
 * runner, in server mode, drives {@link ConformanceServer} with every test case its
 * {@code server-config.yaml} features select (Connect over HTTP/1.1, binary protobuf, identity
 * compression, unary and server streaming) and fails on any case the gateway gets wrong.
 *
 * <p>The runner is the project's Linux x86-64 release, fetched once into the module's build
 * directory and checked against its published SHA-256 before it runs.
 */
class ConnectConformanceIT {

    /**
     * The two cases that send a timeout of 9999999999 ms, about 115 days. gRPC carries a
     * timeout in at most eight digits, so one above 99999999 ms crosses the dispatch transport
     * in whole seconds and the service sees up to a second less; the suite allows half a
     * second. The runner fails when a case named here passes, so this list cannot go stale.
     */
    private static final String ROUNDED_TO_SECONDS = "Connect Timeout Format Requests/**/ten-digits";

    @Test
    void theGatewayPassesTheConnectConformanceSuite() throws Exception {
        // The pinned runner is the Linux x86-64 release; any other platform
        // skips the suite instead of failing the build. CI runs Linux amd64,
        // so the suite always runs where it gates merges.
        org.junit.jupiter.api.Assumptions.assumeTrue(
                System.getProperty("os.name").startsWith("Linux")
                        && List.of("amd64", "x86_64").contains(System.getProperty("os.arch")),
                "connectconformance v" + ConnectConformanceRunner.VERSION + " is pinned to Linux x86-64; skipping on "
                        + System.getProperty("os.name") + "/" + System.getProperty("os.arch"));
        Path runner = ConnectConformanceRunner.install();
        Path config = Files.createTempFile("connect-conformance", ".yaml");
        try (InputStream in = ConnectConformanceIT.class.getResourceAsStream("server-config.yaml")) {
            assertThat(in).as("server-config.yaml on the test classpath").isNotNull();
            Files.copy(in, config, StandardCopyOption.REPLACE_EXISTING);
        }
        String classpath = System.getProperty("protomolt.test.runtimeClasspath");
        assertThat(classpath).as("protomolt.test.runtimeClasspath, set by the build").isNotBlank();
        String java = ProcessHandle.current().info().command().orElseThrow();
        Path log = Files.createTempFile("connect-conformance", ".log");
        Process process = new ProcessBuilder(List.of(runner.toString(), "--mode", "server",
                "--conf", config.toString(), "--known-failing", ROUNDED_TO_SECONDS, "-v", "--",
                java, "-cp", classpath, ConformanceServer.class.getName()))
                .redirectErrorStream(true)
                .redirectOutput(log.toFile())
                .start();
        boolean finished = process.waitFor(15, TimeUnit.MINUTES);
        if (!finished) {
            process.destroyForcibly();
        }
        String output = Files.readString(log, StandardCharsets.UTF_8);
        assertThat(finished).as("the runner finished within 15 minutes:\n%s", output).isTrue();
        assertThat(process.exitValue()).as("connectconformance exit status:\n%s", output).isZero();
        assertThat(output).contains(" passed, 0 failed").doesNotContain("\n0 passed");
    }
}
