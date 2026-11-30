package ai.protomolt.proto.jobs.service.worker;

import io.grpc.Status;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Bounds how many calls one worker has in flight to a single target. Every target gets the
 * same number of permits; a caller holds one for as long as its call needs the target.
 *
 * <p>Targets are keyed by the host they name, normalized so two spellings of one host share
 * one pool: DNS names fold case and drop a trailing root dot, and IP literals canonicalize
 * ({@code 127.000.0.1} is {@code 127.0.0.1}; IPv6 spellings compress alike). DNS aliases are
 * deliberately not unified — that would need resolution, which the worker does not do before
 * the outbound policy check — so two names for one host remain two pools.
 */
final class TargetPermits {

    private final int maxConcurrentPerTarget;
    private final ConcurrentHashMap<String, Semaphore> permits = new ConcurrentHashMap<>();

    TargetPermits(int maxConcurrentPerTarget) {
        if (maxConcurrentPerTarget <= 0) {
            throw new IllegalArgumentException("maxConcurrentPerTarget must be positive; got "
                    + maxConcurrentPerTarget);
        }
        this.maxConcurrentPerTarget = maxConcurrentPerTarget;
    }

    /** Waits for a permit to {@code target} for as long as it takes. */
    Semaphore acquire(String target) {
        Semaphore semaphore = semaphoreFor(target);
        try {
            semaphore.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted acquiring the per-target permit "
                    + "for " + target, e);
        }
        return semaphore;
    }

    /**
     * Waits for a permit to {@code target} for at most {@code waitMillis}.
     *
     * @throws io.grpc.StatusRuntimeException DEADLINE_EXCEEDED when no permit came free in
     *         time, CANCELLED when the wait was interrupted; the call is not made in either
     *         case
     */
    Semaphore acquireWithin(String target, long waitMillis) {
        Semaphore semaphore = semaphoreFor(target);
        try {
            if (semaphore.tryAcquire(waitMillis, TimeUnit.MILLISECONDS)) {
                return semaphore;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED
                    .withDescription("interrupted waiting for a call slot to " + target)
                    .withCause(e)
                    .asRuntimeException();
        }
        throw Status.DEADLINE_EXCEEDED
                .withDescription("no call slot to " + target + " came free within " + waitMillis
                        + " ms (" + maxConcurrentPerTarget + " concurrent call(s) allowed)")
                .asRuntimeException();
    }

    private Semaphore semaphoreFor(String target) {
        return permits.computeIfAbsent(
                normalizeTargetKey(target), key -> new Semaphore(maxConcurrentPerTarget));
    }

    /**
     * The permit-pool key for a {@code host:port} target (IPv6 hosts bracketed or bare):
     * the canonical host spelling with the port rendered as a plain integer. A target that
     * does not parse as host and numeric port keeps its exact spelling, so an unusual form
     * never merges with another target by accident.
     */
    static String normalizeTargetKey(String target) {
        Objects.requireNonNull(target, "target");
        int portSeparator = target.lastIndexOf(':');
        if (portSeparator <= 0 || portSeparator == target.length() - 1) {
            return target;
        }
        String host = target.substring(0, portSeparator);
        String portText = target.substring(portSeparator + 1);
        for (int i = 0; i < portText.length(); i++) {
            if (!Character.isDigit(portText.charAt(i))) {
                return target;
            }
        }
        final int port;
        try {
            port = Integer.parseInt(portText);
        } catch (NumberFormatException notAPort) {
            return target;
        }
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        String canonical = canonicalHost(host);
        String rendered = canonical.indexOf(':') >= 0 ? "[" + canonical + "]" : canonical;
        return rendered + ":" + port;
    }

    private static String canonicalHost(String host) {
        if (host.indexOf(':') >= 0) {
            // An IPv6 literal: parsing it performs no DNS lookup.
            try {
                return InetAddress.getByName(host).getHostAddress();
            } catch (UnknownHostException notAnIpLiteral) {
                return host.toLowerCase(Locale.ROOT);
            }
        }
        String ipv4 = canonicalIpv4(host);
        if (ipv4 != null) {
            return ipv4;
        }
        String dnsName = host.endsWith(".") ? host.substring(0, host.length() - 1) : host;
        return dnsName.toLowerCase(Locale.ROOT);
    }

    /** The canonical dotted quad for an IPv4 literal, or null when {@code host} is not one. */
    private static String canonicalIpv4(String host) {
        StringBuilder canonical = new StringBuilder();
        int start = 0;
        for (int partIndex = 0; partIndex < 4; partIndex++) {
            int dot = partIndex < 3 ? host.indexOf('.', start) : -1;
            int end = partIndex < 3 ? dot : host.length();
            if (end < 0 || end - start < 1 || end - start > 3) {
                return null;
            }
            int octet = 0;
            for (int i = start; i < end; i++) {
                char digit = host.charAt(i);
                if (digit < '0' || digit > '9') {
                    return null;
                }
                octet = octet * 10 + (digit - '0');
            }
            if (octet > 255) {
                return null;
            }
            if (!canonical.isEmpty()) {
                canonical.append('.');
            }
            canonical.append(octet);
            start = end + 1;
        }
        return start == host.length() + 1 ? canonical.toString() : null;
    }
}
