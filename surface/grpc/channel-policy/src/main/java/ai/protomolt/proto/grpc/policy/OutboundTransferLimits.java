package ai.protomolt.proto.grpc.policy;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Function;

/**
 * Budget for one repository or artifact transfer, such as a Git pack or a Maven jar, that
 * {@link OutboundHttpClient#executeTransfer} streams to its destination instead of buffering.
 *
 * <p>It is kept apart from the gRPC message cap and deadline of {@link OutboundChannelPolicy}:
 * those bound one buffered message, while a transfer is bounded by its own byte ceiling, an idle
 * timeout that every read (and the connection set-up) must beat, and an overall deadline. The
 * policy's scheme, host, port, TLS, address, proxy and concurrency rules still apply to every
 * transfer, including each redirect hop.</p>
 *
 * <p>Operators set the budget with {@value #MAX_BYTES_VARIABLE}, {@value #IDLE_TIMEOUT_VARIABLE}
 * and {@value #DEADLINE_VARIABLE}; an unset or blank variable keeps its documented default.</p>
 *
 * @param maxBytes largest response body one transfer may stream
 * @param idleTimeout longest wait for any single read, and for connecting
 * @param deadline longest time one transfer may take from connect to the last byte
 */
public record OutboundTransferLimits(long maxBytes, Duration idleTimeout, Duration deadline) {

    /** Environment variable for {@link #maxBytes()}. */
    public static final String MAX_BYTES_VARIABLE = "PROTOMOLT_OUTBOUND_TRANSFER_MAX_BYTES";
    /** Environment variable for {@link #idleTimeout()}, in milliseconds. */
    public static final String IDLE_TIMEOUT_VARIABLE = "PROTOMOLT_OUTBOUND_TRANSFER_IDLE_TIMEOUT_MS";
    /** Environment variable for {@link #deadline()}, in milliseconds. */
    public static final String DEADLINE_VARIABLE = "PROTOMOLT_OUTBOUND_TRANSFER_DEADLINE_MS";

    /** Default transfer ceiling: 2 GiB. */
    public static final long DEFAULT_MAX_BYTES = 2L * 1024 * 1024 * 1024;
    /** Default idle timeout: 60 seconds without a byte. */
    public static final Duration DEFAULT_IDLE_TIMEOUT = Duration.ofSeconds(60);
    /** Default overall transfer deadline: 30 minutes. */
    public static final Duration DEFAULT_DEADLINE = Duration.ofMinutes(30);

    public OutboundTransferLimits {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("transfer max bytes must be positive");
        }
        requirePositiveMillis(idleTimeout, "transfer idle timeout");
        requirePositiveMillis(deadline, "transfer deadline");
        if (idleTimeout.toMillis() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("transfer idle timeout is too large");
        }
    }

    /** The documented defaults: 2 GiB, 60 s idle, 30 min overall. */
    public static OutboundTransferLimits defaults() {
        return new OutboundTransferLimits(DEFAULT_MAX_BYTES, DEFAULT_IDLE_TIMEOUT, DEFAULT_DEADLINE);
    }

    /** Reads the three variables from the process environment. */
    public static OutboundTransferLimits fromEnvironment() {
        return fromEnvironment(System::getenv);
    }

    /**
     * Reads the three variables through {@code environment}; an unset or blank value keeps the
     * default, and anything other than a positive integer is refused with the variable's name.
     */
    public static OutboundTransferLimits fromEnvironment(Function<String, String> environment) {
        Objects.requireNonNull(environment, "environment");
        long maxBytes = positive(environment, MAX_BYTES_VARIABLE, DEFAULT_MAX_BYTES);
        long idleMillis = positive(environment, IDLE_TIMEOUT_VARIABLE, DEFAULT_IDLE_TIMEOUT.toMillis());
        long deadlineMillis = positive(environment, DEADLINE_VARIABLE, DEFAULT_DEADLINE.toMillis());
        try {
            return new OutboundTransferLimits(
                    maxBytes, Duration.ofMillis(idleMillis), Duration.ofMillis(deadlineMillis));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(IDLE_TIMEOUT_VARIABLE + ": " + e.getMessage(), e);
        }
    }

    /** A copy with another byte ceiling. */
    public OutboundTransferLimits withMaxBytes(long bytes) {
        return new OutboundTransferLimits(bytes, idleTimeout, deadline);
    }

    /** A copy with another idle timeout. */
    public OutboundTransferLimits withIdleTimeout(Duration timeout) {
        return new OutboundTransferLimits(maxBytes, timeout, deadline);
    }

    /** A copy with another overall deadline. */
    public OutboundTransferLimits withDeadline(Duration overall) {
        return new OutboundTransferLimits(maxBytes, idleTimeout, overall);
    }

    int idleMillis() {
        return (int) idleTimeout.toMillis();
    }

    private static long positive(Function<String, String> environment, String variable, long fallback) {
        String raw = environment.apply(variable);
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        long value;
        try {
            value = Long.parseLong(raw.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(variable + " must be a positive integer", e);
        }
        if (value <= 0) {
            throw new IllegalArgumentException(variable + " must be a positive integer");
        }
        return value;
    }

    private static void requirePositiveMillis(Duration duration, String what) {
        if (duration == null || duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException(what + " must be positive");
        }
        try {
            if (duration.toMillis() <= 0) {
                throw new IllegalArgumentException(what + " must be at least 1ms");
            }
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException(what + " is too large", e);
        }
    }
}
