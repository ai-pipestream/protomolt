package ai.protomolt.proto.repo.blob.s3;

import java.time.Duration;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * Test-fixture startup only: RustFS can answer /health before its S3 subsystems are ready. Until
 * they are, it answers S3 requests with 503 and names the missing one in the header
 * {@code x-rustfs-readiness-pending}.
 */
public final class RustFsReadiness {
    private RustFsReadiness() {}

    /** Waits up to a minute until {@code client} gets an answer from the S3 service. */
    public static void awaitServing(S3Client client) throws InterruptedException {
        awaitServing(client, Duration.ofSeconds(60));
    }

    /**
     * Asks for the bucket list until the service answers. Only a 503 is asked again, and the last
     * one is thrown when {@code timeout} is over; every other failure is thrown at once.
     */
    public static void awaitServing(S3Client client, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            try {
                client.listBuckets();
                return;
            } catch (S3Exception pending) {
                // Match the existing restart wait in RustFsDamagedObjectReadIT.
                // Authentication and other failures remain immediate failures;
                // persistent unavailability retains the provider exception.
                if (pending.statusCode() != 503 || System.nanoTime() >= deadline) throw pending;
                Thread.sleep(250);
            }
        }
    }
}
